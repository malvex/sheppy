from datetime import datetime, timedelta, timezone
from typing import Any, overload
from urllib.parse import urlparse
from uuid import UUID

from ._backend.base import Backend
from ._backend.utils import apply_task_ttl_defaults, resolve_ttl_config
from ._config import config
from ._task_factory import TaskFactory
from .exceptions import TaskCancellationError
from .experimental._workflow import Workflow, WorkflowResult, WorkflowRunner
from .models import R, Task, TaskCron


def _create_backend_from_url(url: str, backend_kwargs: dict[str, Any] | None = None) -> Backend:
    """Create a backend instance from a URL string."""
    options = dict(backend_kwargs or {})
    if "url" in options:
        raise ValueError("backend_kwargs cannot contain 'url'")

    try:
        parsed = urlparse(url)
    except Exception as e:
        raise ValueError(f"Invalid backend URL: {url}") from e

    if not parsed.scheme:
        raise ValueError(f"Invalid backend URL: {url}")

    scheme = parsed.scheme.lower()

    if scheme in ("redis+cluster", "rediss+cluster"):
        scheme = scheme.removesuffix("+cluster")
        url = parsed._replace(scheme=scheme).geturl()
        options["cluster"] = True

    if scheme in ("redis", "rediss"):
        # circular import
        from ._backend.redis import RedisBackend  # noqa: PLC0415
        return RedisBackend(url=url, **options)

    if scheme == "memory":
        from ._backend.memory import InMemoryBackend  # noqa: PLC0415
        return InMemoryBackend(**options)

    raise ValueError(f"Unsupported backend protocol: {scheme}")


class ExperimentalQueue:
    """Here be dragons!

    Anything in this class is by definition considered unstable and unsupported.
    API may change at any time and without backwards compatibility.
    """
    def __init__(self, queue: "Queue"):
        self._queue = queue

    async def cancel(self, task: Task | UUID | str) -> Task:
        """Cancel a pending or scheduled task.

        Args:
            task: Instance of a Task or its ID.

        Returns:
            The updated Task instance with status 'cancelled'.

        Raises:
            TaskCancellationError: If the task cannot be cancelled - either it
                was already claimed by a worker, it already finished, or it
                does not exist.

        Example:
            ```python
            q = Queue(...)

            await q.schedule(task, timedelta(minutes=10))

            cancelled = await q.experimental.cancel(task)
            assert cancelled.status == 'cancelled'
            ```
        """
        await self.__ensure_backend_is_connected()

        task_id = str(task.id if isinstance(task, Task) else task)
        task_data = await self._queue.backend.cancel(self._queue.name, task_id)

        if task_data is None:
            raise TaskCancellationError(f"Task {task_id} could not be cancelled.")

        return Task.model_validate(task_data)

    async def delete(self, task: Task | UUID | str) -> bool:
        """Hard-delete a finished task's stored metadata.

        Only tasks in a terminal state (completed, failed, crashed, cancelled) can be deleted.

        Args:
            task: Instance of a Task or its ID.

        Returns:
            True if the task existed and was deleted, False if it was not found.

        Raises:
            ValueError: If the task has not finished yet.

        Example:
            ```python
            q = Queue(...)

            await q.experimental.cancel(task)
            deleted = await q.experimental.delete(task)
            assert deleted is True
            ```
        """
        _task = await self._queue.get_task(task)
        if not _task:
            return False

        if _task.finished_at is None:
            raise ValueError("Only finished tasks can be deleted, cancel the task first")

        return await self._queue.backend.delete_task(self._queue.name, str(_task.id))

    async def add_workflow(self, workflow: Workflow) -> WorkflowResult:
        """Add a workflow into the queue."""
        await self.__ensure_backend_is_connected()

        workflow.__dict__ |= resolve_ttl_config(
            {"ttl": workflow.ttl, "error_ttl": workflow.error_ttl},
            ttl=self._queue.backend.ttl,
            error_ttl=self._queue.backend.error_ttl,
        )
        result = WorkflowRunner(workflow).run()

        await self._queue.backend.store_workflow(self._queue.name, result.workflow.model_dump(mode='json'))

        if result.pending_tasks:
            await self._queue.add(result.pending_tasks)

        return result

    @overload
    async def wait_for_workflow(self, workflow: Workflow | UUID | str, timeout: float = 0) -> Workflow | None: ...

    @overload
    async def wait_for_workflow(self, workflow: list[Workflow | UUID | str], timeout: float = 0) -> dict[UUID, Workflow]: ...

    async def wait_for_workflow(self, workflow: Workflow | UUID | str | list[Workflow | UUID | str], timeout: float = 0) -> dict[UUID, Workflow] | Workflow | None:
        """Wait for workflow to finish (complete or fail) and return the updated workflow.

        Args:
            workflow: Instance of a Workflow or its ID, or list of Workflow instances/IDs for batch mode.
            timeout: Maximum time to wait in seconds. Default is 0 (wait indefinitely).<br>
                     A negative value returns immediately with whatever has finished so far.<br>
                     In batch mode, this is the maximum time to wait for all workflows to finish.

        Returns:
            The finished Workflow, or None if no workflow with the given ID exists
            (or, with a negative timeout, it has not finished yet).<br>In *batch mode*,
            returns a dictionary of Workflow IDs to finished Workflow instances.

        Raises:
            TimeoutError: If a positive timeout expires before all given workflows
                have finished (in both single and batch mode).

        Example:
            ```python
            q = Queue(...)
            result = await q.experimental.add_workflow(my_workflow(5))

            # wait indefinitely for the workflow to finish
            wf = await q.experimental.wait_for_workflow(result.workflow.id)
            assert wf.completed
            print(wf.final_result)

            # wait up to 5 seconds
            try:
                wf = await q.experimental.wait_for_workflow(result.workflow, timeout=5)
            except TimeoutError:
                print("Workflow did not finish within timeout")

            # batch mode
            finished = await q.experimental.wait_for_workflow([wf1, wf2], timeout=10)
            for workflow_id, wf in finished.items():
                print(f"Workflow {workflow_id} completed: {wf.completed}")
            ```
        """
        await self.__ensure_backend_is_connected()

        workflow_ids, batch_mode = self._get_workflow_ids(workflow)
        workflow_results = await self._queue.backend.get_workflow_results(self._queue.name, workflow_ids, timeout)

        if batch_mode:
            return {UUID(wf_id): Workflow.model_validate(wf) for wf_id, wf in workflow_results.items()}

        wf_data = workflow_results.get(workflow_ids[0])

        return Workflow.model_validate(wf_data) if wf_data else None

    @overload
    async def get_workflow(self, workflow: Workflow | UUID | str) -> Workflow | None: ...

    @overload
    async def get_workflow(self, workflow: list[Workflow | UUID | str]) -> dict[UUID, Workflow]: ...

    async def get_workflow(self, workflow: Workflow | UUID | str | list[Workflow | UUID | str]) -> dict[UUID, Workflow] | Workflow | None:
        """Get a workflow by ID, or multiple workflows in batch mode.

        Args:
            workflow: Workflow instance or its ID, or a list of instances/IDs
                for batch mode.

        Returns:
            The Workflow, or None if not found. In batch mode, a dictionary
            of workflow IDs to Workflow instances (only found workflows).
        """
        await self.__ensure_backend_is_connected()

        batch_mode = isinstance(workflow, list)
        if not batch_mode:
            workflow = [workflow]  # type: ignore

        workflow_ids = [str(w.id if isinstance(w, Workflow) else w) for w in workflow]  # type: ignore

        results = await self._queue.backend.get_workflows(self._queue.name, workflow_ids)

        if batch_mode:
            return {UUID(wf_id): Workflow.model_validate(wf) for wf_id, wf in results.items()}

        if workflow_ids[0] in results:
            return Workflow.model_validate(results[workflow_ids[0]])
        return None

    async def get_all_workflows(self) -> list[Workflow]:
        """List all workflows, including completed and failed ones.

        Returns:
            List of all workflows
        """
        await self.__ensure_backend_is_connected()

        workflows_data = await self._queue.backend.get_all_workflows(self._queue.name)
        return [Workflow.model_validate(wf) for wf in workflows_data]

    async def get_pending_workflows(self) -> list[Workflow]:
        """List workflows that still have unfinished tasks.

        Returns:
            List of pending workflows
        """
        await self.__ensure_backend_is_connected()

        workflows_data = await self._queue.backend.get_pending_workflows(self._queue.name)
        return [Workflow.model_validate(wf) for wf in workflows_data]

    async def delete_workflow(self, workflow: Workflow | UUID | str) -> bool:
        """Delete a workflow.

        Args:
            workflow: Workflow instance or its ID.

        Returns:
            True if the workflow was deleted, False if it did not exist.
        """
        await self.__ensure_backend_is_connected()

        workflow_id = str(workflow.id if isinstance(workflow, Workflow) else workflow)
        return await self._queue.backend.delete_workflow(self._queue.name, workflow_id)

    def _get_workflow_ids(self, workflow: list[Workflow | UUID | str] | Workflow | UUID | str) -> tuple[list[str], bool]:
        batch_mode = True
        if not isinstance(workflow, list):
            workflow = [workflow]
            batch_mode = False

        # set to deduplicate workflow ids
        workflow_ids = list({str(w.id if isinstance(w, Workflow) else w) for w in workflow})

        return workflow_ids, batch_mode

    async def _resume_workflow(self, workflow: Workflow | UUID | str, task_results: dict[UUID, Task] | None = None) -> WorkflowResult:
        await self.__ensure_backend_is_connected()

        if isinstance(workflow, (UUID, str)):
            w_id = str(workflow)
            wf_data = await self._queue.backend.get_workflows(self._queue.name, [w_id])
            if not wf_data.get(w_id):
                raise ValueError(f"Workflow not found: {workflow}")
            workflow = Workflow.model_validate(wf_data[w_id])

        if workflow.completed or workflow.exception:
            # already finished - nothing to resume
            return WorkflowResult(workflow=workflow, pending_tasks=[])

        if task_results is None:
            task_results = await self._get_workflow_task_results(workflow)

        previous_step_count = len(workflow.task_order)
        result = WorkflowRunner(workflow, task_results=task_results).run()

        # store only when the state actually changed, so that a no-op resume
        # cannot clobber a concurrent advancing resume (last write wins)
        state_changed = (
            result.workflow.completed
            or result.workflow.exception is not None
            or len(result.workflow.task_order) != previous_step_count
        )
        if state_changed:
            await self._queue.backend.store_workflow(self._queue.name, result.workflow.model_dump(mode='json'))

        # pending tasks are usually already queued. re-adding deduplicates by
        # task ID and covers the crash window between storing and adding
        if result.pending_tasks:
            await self._queue.add(result.pending_tasks)

        return result

    async def _get_workflow_task_results(self, workflow: Workflow) -> dict[UUID, Task]:
        if not workflow.task_order:
            return {}

        return await self._queue.get_task([UUID(tid) for tid in workflow.task_order])

    async def __ensure_backend_is_connected(self) -> None:
        """Automatically connects backend on first async call."""
        if not self._queue.backend.is_connected:
            await self._queue.backend.connect()


class Queue:
    """
    Main entry point for adding, scheduling, and tracking tasks. Workers execute them.

    Args:
        backend: An instance of task backend (e.g. `sheppy.RedisBackend`),<br>
                 or a URL string to automatically infer a backend:<br>
                 - `redis://host:port` or `rediss://host:port` (TLS) for RedisBackend<br>
                 - `redis+cluster://host:port` or `rediss+cluster://host:port` (TLS) for Redis Cluster<br>
                 - `memory://` for InMemoryBackend<br>
                 If not provided, uses `SHEPPY_BACKEND_URL` environment variable.
        name: Name of the queue. Defaults to `SHEPPY_QUEUE` env var or "default".
        backend_kwargs: Options forwarded to the backend constructor when backend is a URL string.

    Raises:
        ValueError: If no backend is provided and `SHEPPY_BACKEND_URL` is not set,
            or if the URL scheme is not supported.
    """

    def __init__(
        self,
        backend: Backend | str | None = None,
        name: str | None = None,
        *,
        backend_kwargs: dict[str, Any] | None = None,
    ):
        self.name = name if name is not None else config.queue

        if backend is None:
            # done like this to make mypy happy
            backend = config.backend_url
            if backend is None:
                raise ValueError("No backend provided. Either pass a backend instance/URL or set SHEPPY_BACKEND_URL environment variable.")

        if isinstance(backend, str):
            self.backend = _create_backend_from_url(backend, backend_kwargs)
        else:
            if backend_kwargs is not None:
                raise ValueError("backend_kwargs can only be used when backend is a URL string")

            self.backend = backend

        self.experimental = ExperimentalQueue(self)

    @overload
    async def add(self, task: Task[R]) -> Task[R] | None: ...

    @overload
    async def add(self, task: list[Task[R]]) -> list[Task[R] | None]: ...

    async def add(self, task: Task[R] | list[Task[R]]) -> Task[R] | None | list[Task[R] | None]:
        """
        Add task into the queue. Accept list of tasks for batch add.

        Args:
            task: Instance of a Task, or list of Task instances for batch mode.

        Returns:
            The added task, or None if its ID already exists. In batch mode,
            returns a list in input order with None for tasks that already exist.

        Raises:
            BackendError: If the backend cannot store or enqueue tasks.

        Example:
            ```python
            q = Queue(...)
            added = await q.add(task)
            assert added is task

            # batch mode
            added_tasks = await q.add([task1, task2])
            assert added_tasks == [task1, task2]
            ```
        """
        await self.__ensure_backend_is_connected()

        if isinstance(task, list):
            tasks = [t.model_dump(mode='json') for t in task]
            success = await self.backend.append(self.name, tasks)
            return [t if added else None for t, added in zip(task, success, strict=True)]

        success = await self.backend.append(self.name, [task.model_dump(mode='json')])
        return task if success[0] else None

    @overload
    async def get_task(self, task: Task[R] | UUID | str) -> Task[R] | None: ...

    @overload
    async def get_task(self, task: list[Task[R] | UUID | str]) -> dict[UUID, Task[R]]: ...

    async def get_task(self, task: Task[R] | UUID | str | list[Task[R] | UUID | str]) -> dict[UUID, Task[R]] | Task[R] | None:
        """Get task by id.

        Args:
            task: Instance of a Task or its ID, or list of Task instances/IDs for batch mode.

        Returns:
            Instance of a Task or None if not found.<br>In *batch mode*, returns Dictionary of Task IDs to Task instances.
        """
        await self.__ensure_backend_is_connected()

        task_ids, batch_mode = self._get_task_ids(task)
        task_results = await self.backend.get_tasks(self.name, task_ids)

        if batch_mode:
            return {UUID(t_id): Task.model_validate(t) for t_id, t in task_results.items()}

        td = task_results.get(task_ids[0])

        return Task.model_validate(td) if td else None

    async def get_all_tasks(self) -> list[Task]:
        """Get all tasks, including completed/failed ones.

        Returns:
            List of all tasks
        """
        await self.__ensure_backend_is_connected()
        tasks_data = await self.backend.get_all_tasks(self.name)
        return [Task.model_validate(t) for t in tasks_data]

    async def get_pending(self, count: int = 1) -> list[Task]:
        """List pending tasks without removing them from the queue.

        Args:
            count: Number of pending tasks to retrieve.

        Returns:
            List of pending tasks

        Raises:
            ValueError: If count is less than 1.
        """
        if count <= 0:
            raise ValueError("Value must be larger than zero")

        await self.__ensure_backend_is_connected()

        return [Task.model_validate(t) for t in await self.backend.get_pending(self.name, count)]

    async def schedule(self, task: Task[R], at: datetime | timedelta) -> Task[R] | None:
        """Schedule task to be processed after certain time.

        Args:
            task: Instance of a Task
            at: When to process the task.<br>
                If timedelta is provided, it will be added to current time.<br>
                If datetime is provided, it must be offset-aware (i.e. have timezone info).

        Returns:
            The scheduled task, or None if its ID already exists.

        Raises:
            TypeError: If the provided datetime is naive (has no timezone info).

        Example:
            ```python
            from datetime import datetime, timedelta, timezone

            q = Queue(...)
            # schedule task to be processed after 10 minutes
            scheduled = await q.schedule(task, timedelta(minutes=10))
            assert scheduled is task

            # ... or at specific time
            await q.schedule(task, datetime(2027, 1, 1, tzinfo=timezone.utc))
            ```
        """
        await self.__ensure_backend_is_connected()

        if isinstance(at, timedelta):
            at = datetime.now(timezone.utc) + at

        if not at.tzinfo:
            raise TypeError("provided datetime must be offset-aware")

        task.__dict__["scheduled_at"] = at
        task.__dict__["status"] = "scheduled"

        success = await self.backend.schedule(self.name, task.model_dump(mode="json"), at)
        return task if success else None

    async def get_scheduled(self) -> list[Task]:
        """List scheduled tasks.

        Returns:
            List of scheduled tasks
        """
        await self.__ensure_backend_is_connected()
        return [Task.model_validate(t) for t in await self.backend.get_scheduled(self.name)]

    @overload
    async def wait_for(self, task: Task[R] | UUID | str, timeout: float = 0) -> Task[R] | None: ...

    @overload
    async def wait_for(self, task: list[Task[R] | UUID | str], timeout: float = 0) -> dict[UUID, Task[R]]: ...

    async def wait_for(self, task: Task[R] | UUID | str | list[Task[R] | UUID | str], timeout: float = 0) -> dict[UUID, Task[R]] | Task[R] | None:
        """Wait for task to finish and return the updated task instance.

        Args:
            task: Instance of a Task or its ID, or list of Task instances/IDs for batch mode.
            timeout: Maximum time to wait in seconds. Default is 0 (wait indefinitely).<br>
                     A negative value returns immediately with whatever has finished so far.<br>
                     In batch mode, this is the maximum time to wait for all tasks to complete.

        Returns:
            The finished Task, or None (only possible with a negative timeout when the task
            has not finished yet).<br>In *batch mode*, returns a dictionary of Task IDs to
            finished Task instances.

        Raises:
            TimeoutError: If a positive timeout expires before all given tasks have finished
                (in both single and batch mode).

        Example:
            ```python
            q = Queue(...)

            # wait indefinitely for task to complete
            updated_task = await q.wait_for(task)
            assert updated_task.status == 'completed'

            # wait up to 5 seconds for task to complete
            try:
                updated_task = await q.wait_for(task, timeout=5)
                assert updated_task.status == 'completed'
            except TimeoutError:
                print("Task did not complete within timeout")

            # batch mode
            updated_tasks = await q.wait_for([task1, task2, task3], timeout=10)

            for task_id, task in updated_tasks.items():
                print(f"Task {task_id} status: {task.status}")
            ```
        """
        await self.__ensure_backend_is_connected()

        task_ids, batch_mode = self._get_task_ids(task)
        task_results = await self.backend.get_results(self.name, task_ids, timeout)

        if batch_mode:
            return {UUID(t_id): Task.model_validate(t) for t_id, t in task_results.items()}

        td = task_results.get(task_ids[0])

        return Task.model_validate(td) if td else None

    async def retry(self, task: Task[R] | UUID | str, at: datetime | timedelta | None = None, force: bool = False) -> Task[R] | None:
        """Retry failed task.

        Args:
            task: Instance of a Task or its ID
            at: When to retry the task.<br>
                - If None (default), retries immediately.<br>
                - If timedelta is provided, it will be added to current time.<br>
                - If datetime is provided, it must be offset-aware (i.e. have timezone info).
            force: If True, allows retrying even if task has completed successfully. Defaults to False.

        Returns:
            The re-queued task, or None if no task with the given ID exists.

        Raises:
            ValueError: If task has already completed successfully and force is not set to True or if the task has not finished yet.
            TypeError: If provided datetime is not offset-aware.

        Example:
            ```python
            q = Queue(...)

            # retry task immediately
            retried = await q.retry(task)
            assert retried is not None

            # or retry after 5 minutes
            await q.retry(task, at=timedelta(minutes=5))

            # or at specific time
            await q.retry(task, at=datetime(2027, 1, 1, tzinfo=timezone.utc))

            # force retry even if task is completed (= finished successfully)
            await q.retry(task, force=True)
            ```
        """
        _task = await self.get_task(task)  # ensure_backend_is_connected is called in get_task already
        if _task is None:
            return None

        if not force and _task.status == 'completed':
            raise ValueError("Task has already completed successfully, use force to retry anyways")

        if _task.status in ('new', 'pending', 'scheduled', 'processing'):
            raise ValueError(f"Cannot retry task with status {_task.status!r}")

        needs_update = False  # temp hack
        if _task.finished_at:
            needs_update = True
            _task.__dict__["last_retry_at"] = datetime.now(timezone.utc)
            _task.__dict__["next_retry_at"] = datetime.now(timezone.utc)
            _task.__dict__["finished_at"] = None

        if at:
            if isinstance(at, timedelta):
                at = datetime.now(timezone.utc) + at

            if not at.tzinfo:
                raise TypeError("provided datetime must be offset-aware")

            if needs_update:
                _task.__dict__["next_retry_at"] = at
                _task.__dict__["scheduled_at"] = at
                _task.__dict__["status"] = "scheduled"

            schedule_success = await self.backend.schedule(self.name, _task.model_dump(mode="json"), at, unique=False)
            return _task if schedule_success else None

        _task.__dict__["status"] = "new"
        append_success = await self.backend.append(self.name, [_task.model_dump(mode="json")], unique=False)
        return _task if append_success[0] else None

    async def size(self) -> int:
        """Get number of pending tasks in the queue.

        Returns:
            Number of pending tasks

        Example:
            ```python
            q = Queue(...)

            await q.add(task)

            count = await q.size()
            assert count == 1
            ```
        """
        await self.__ensure_backend_is_connected()
        return await self.backend.size(self.name)

    async def clear(self) -> int:
        """Clear all tasks, including completed ones."""
        await self.__ensure_backend_is_connected()
        return await self.backend.clear(self.name)

    async def add_cron(self, task: Task, cron: str) -> TaskCron | None:
        """Add a cron job to run a task on a schedule.

        Args:
            task: Instance of a Task
            cron: Cron expression string (e.g. "*/5 * * * *" to run every 5 minutes)

        Returns:
            The added cron, or None if an identical cron
            (same task and expression) already exists.

        Example:
            ```python
            q = Queue(...)

            @task
            async def say_hello(to: str) -> str:
                print(f"[{datetime.now()}] Hello, {to}!")

            # schedule task to run every minute
            created_cron = await q.add_cron(say_hello("World"), "* * * * *")
            assert created_cron is not None
            ```
        """
        await self.__ensure_backend_is_connected()
        task = apply_task_ttl_defaults(task, ttl=self.backend.ttl, error_ttl=self.backend.error_ttl)
        task_cron = TaskFactory.create_cron_from_task(task, cron)
        success = await self.backend.add_cron(self.name, str(task_cron.deterministic_id), task_cron.model_dump(mode="json"))
        return task_cron if success else None

    async def delete_cron(self, task: Task, cron: str) -> bool:
        """Delete a cron job.

        Args:
            task: Instance of a Task
            cron: Cron expression string used when adding the cron job

        Returns:
            Success boolean

        Example:
            ```python
            q = Queue(...)

            # delete previously added cron job
            success = await q.delete_cron(say_hello("World"), "* * * * *")
            assert success is True
            ```
        """
        await self.__ensure_backend_is_connected()
        task_cron = TaskFactory.create_cron_from_task(task, cron)
        return await self.backend.delete_cron(self.name, str(task_cron.deterministic_id))

    async def get_crons(self) -> list[TaskCron]:
        """List all cron jobs.

        Returns:
            List of TaskCron instances

        Example:
            ```python
            q = Queue(...)

            crons = await q.get_crons()

            for cron in crons:
                print(f"Cron ID: {cron.id}, Expression: {cron.expression}, TaskSpec: {cron.spec}")
            ```
        """
        await self.__ensure_backend_is_connected()
        return [TaskCron.model_validate(tc) for tc in await self.backend.get_crons(self.name)]

    async def _store_cron(self, cron: TaskCron) -> bool:
        await self.__ensure_backend_is_connected()
        return await self.backend.add_cron(self.name, str(cron.deterministic_id), cron.model_dump(mode="json"))

    async def _delete_task_cron(self, cron: TaskCron) -> bool:
        await self.__ensure_backend_is_connected()
        return await self.backend.delete_cron(self.name, str(cron.deterministic_id))

    async def _pop_pending(self, limit: int = 1, timeout: float | None = None) -> list[Task]:
        """Get next task to process. Internal method used by workers.

        Args:
            limit: Maximum number of tasks to return
            timeout: Timeout for waiting for tasks

        Returns:
            List of popped tasks
        """
        await self.__ensure_backend_is_connected()

        if limit <= 0:
            raise ValueError("Pop limit must be greater than zero.")

        tasks_data = await self.backend.pop(self.name, limit, timeout)
        tasks = []

        rate_limited_ids = []

        for task_data in tasks_data:
            task = Task.model_validate(task_data)

            if task.config.rate_limit:
                rl = task.config.rate_limit
                key = rl.get("key", task.spec.func)

                wait = await self.backend.acquire_rate_limit(
                    self.name,
                    key,
                    rl["max_rate"],
                    rl["rate_period"],
                    strategy=rl.get("strategy", "sliding_window"),
                    task_id=str(task.id),
                )

                if wait is not None:
                    scheduled_at = datetime.now(timezone.utc) + timedelta(seconds=wait)
                    task.__dict__["status"] = "scheduled"
                    task.__dict__["scheduled_at"] = scheduled_at
                    await self.backend.schedule(self.name, task.model_dump(mode='json'), scheduled_at, unique=False)
                    rate_limited_ids.append(str(task.id))
                    continue

            tasks.append(task)

        if rate_limited_ids:
            await self.backend.acknowledge(self.name, rate_limited_ids)

        return tasks

    async def _store_result(self, task: Task) -> bool:
        """Store task result. Internal method used by workers.

        Args:
            task: Instance of a Task

        Returns:
            Success boolean
        """
        await self.__ensure_backend_is_connected()
        return await self.backend.store_result(self.name, task.model_dump(mode='json'))

    async def _enqueue_scheduled(self, now: datetime | None = None) -> list[Task]:
        """Enqueue scheduled tasks that are ready to be processed. Internal method used by workers.

        Args:
            now: Current time for scheduling

        Returns:
            List of enqueued tasks
        """
        await self.__ensure_backend_is_connected()

        tasks_data = await self.backend.pop_scheduled(self.name, now)
        for i in range(len(tasks_data)):
            tasks_data[i]['status'] = "pending"

        tasks = [Task.model_validate(t) for t in tasks_data]
        await self.backend.append(self.name, tasks_data, unique=False)

        return tasks

    async def __ensure_backend_is_connected(self) -> None:
        """Automatically connects backend on first async call."""
        if not self.backend.is_connected:
            await self.backend.connect()

    def _get_task_ids(self, task: list[Task | UUID | str] | Task | UUID | str) -> tuple[list[str], bool]:
        batch_mode = True
        if not isinstance(task, list):
            task = [task]
            batch_mode = False

        # set to deduplicate task ids
        task_ids = list({str(t.id if isinstance(t, Task) else t) for t in task})

        return task_ids, batch_mode
