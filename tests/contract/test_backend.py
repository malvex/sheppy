import asyncio
import os
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

import pytest
from pydantic.type_adapter import TypeAdapter

from sheppy import Backend, BackendError
from sheppy._backend.redis import RedisBackend
from sheppy._backend.utils import apply_ttl_defaults_to_data
from sheppy._task_factory import Task, TaskFactory
from tests.dependencies import add_retriable, simple_async_task

Q = "pytest"
TASK_ID = UUID("47d88514-a5bb-488f-bd6e-9a442c732da5")
TASK_CRON_ID = UUID("2ee47ad3-0de2-4d54-854e-20259c45e7ca")

# don't even ask... *sigh*
IS_CI = os.getenv("CI", False) == "true"

DEFAULT_TTL = None
DEFAULT_ERROR_TTL = "inherit"


def _apply_ttl_defaults_to_data(task_data: dict[str, Any]):
    return apply_ttl_defaults_to_data(task_data, ttl=DEFAULT_TTL, error_ttl=DEFAULT_ERROR_TTL)


@pytest.fixture
def task_dict():
    task_data = simple_async_task(1, 2).model_dump(mode="json")
    return _apply_ttl_defaults_to_data(task_data)


@pytest.fixture
def tasks(datetime_now: datetime) -> dict[str, dict]:

    def _set_completed(task: Task) -> Task:
        return task.model_copy(
            deep=True,
            update={
                "completed": True,
                "error": None,
                "result": 3,
                "finished_at": datetime_now,
            },
        )

    def _set_failed(task: Task) -> Task:
        return task.model_copy(
            deep=True,
            update={
                "completed": False,
                "error": "Exception: some error happened",
                "result": None,
                "finished_at": datetime_now,
            },
        )

    def _set_failed_should_retry(task: Task) -> Task:
        return task.model_copy(
            deep=True,
            update={
                "completed": False,
                "error": "Exception: some error happened",
                "result": None,
                "retry_count": 1,
                "last_retry_at": datetime_now - timedelta(seconds=6),
                "next_retry_at": datetime_now - timedelta(seconds=5),
                "scheduled_at": datetime_now - timedelta(seconds=5),
                "finished_at": None,
            },
        )

    # standard tasks
    task_new = simple_async_task(1, 2)
    # task_new.id = TASK_ID
    task_new.__dict__["created_at"] = datetime_now - timedelta(seconds=10)

    task_completed = task_new.model_copy(deep=True)
    task_completed = _set_completed(task_completed)

    task_failed = task_new.model_copy(deep=True)
    task_failed = _set_failed(task_failed)

    # scheduled tasks
    task_scheduled = task_new.model_copy(deep=True)
    task_scheduled.__dict__["scheduled_at"] = datetime_now - timedelta(seconds=5)

    task_scheduled_completed = task_scheduled.model_copy(deep=True)
    task_scheduled_completed = _set_completed(task_scheduled_completed)

    task_scheduled_failed = task_scheduled.model_copy(deep=True)
    task_scheduled_failed = _set_failed(task_scheduled_failed)

    # cron tasks
    _task_cron = TaskFactory.create_cron_from_task(task_new, "* * * * *")
    _next_run = _task_cron.next_run(datetime_now - timedelta(minutes=1))

    task_cron_new = _task_cron.create_task(_next_run)
    # task_cron_new.id = TASK_ID
    task_cron_new.__dict__["scheduled_at"] = _next_run

    task_cron_completed = task_cron_new.model_copy(deep=True)
    task_cron_completed = _set_completed(task_cron_completed)

    task_cron_failed = task_cron_new.model_copy(deep=True)
    task_cron_failed = _set_failed(task_cron_failed)

    # retriable tasks
    task_retriable_new = add_retriable(1, 2)
    # task_retriable_new.id = TASK_ID
    task_retriable_new.__dict__["created_at"] = datetime_now - timedelta(seconds=10)

    task_retriable_completed = task_retriable_new.model_copy(deep=True)
    task_retriable_completed = _set_completed(task_retriable_completed)

    task_retriable_failed_should_retry = task_retriable_new.model_copy(deep=True)
    task_retriable_failed_should_retry = _set_failed_should_retry(task_retriable_failed_should_retry)

    task_retriable_retried_completed = task_retriable_failed_should_retry.model_copy(deep=True)
    task_retriable_retried_completed = _set_completed(task_retriable_retried_completed)

    task_retriable_retried_failed = task_retriable_failed_should_retry.model_copy(deep=True)
    task_retriable_retried_failed = _set_failed(task_retriable_retried_failed)

    # scheduled retriable tasks
    task_retriable_scheduled = task_retriable_new.model_copy(deep=True)
    task_retriable_scheduled.__dict__["scheduled_at"] = datetime_now - timedelta(seconds=5)

    task_retriable_scheduled_completed = task_retriable_scheduled.model_copy(deep=True)
    task_retriable_scheduled_completed = _set_completed(task_retriable_scheduled_completed)

    task_retriable_scheduled_failed_should_retry = task_retriable_scheduled.model_copy(deep=True)
    task_retriable_scheduled_failed_should_retry = _set_failed_should_retry(task_retriable_scheduled_failed_should_retry)

    task_retriable_scheduled_retried_completed = task_retriable_scheduled_failed_should_retry.model_copy(deep=True)
    task_retriable_scheduled_retried_completed = _set_completed(task_retriable_scheduled_retried_completed)

    task_retriable_scheduled_retried_failed = task_retriable_scheduled_failed_should_retry.model_copy(deep=True)
    task_retriable_scheduled_retried_failed = _set_failed(task_retriable_scheduled_retried_failed)

    # cron tasks
    _task_retriable_cron = TaskFactory.create_cron_from_task(task_retriable_new, "* * * * *")
    _next_run = _task_retriable_cron.next_run(datetime_now - timedelta(minutes=1))

    task_retriable_cron_new = _task_retriable_cron.create_task(_next_run)
    # task_retriable_cron_new.id = TASK_ID
    task_retriable_cron_new.__dict__["scheduled_at"] = _next_run

    task_retriable_cron_completed = task_retriable_cron_new.model_copy(deep=True)
    task_retriable_cron_completed = _set_completed(task_retriable_cron_completed)

    task_retriable_cron_failed_should_retry = task_retriable_cron_new.model_copy(deep=True)
    task_retriable_cron_failed_should_retry = _set_failed_should_retry(task_retriable_cron_failed_should_retry)

    task_retriable_cron_retried_completed = task_retriable_cron_failed_should_retry.model_copy(deep=True)
    task_retriable_cron_retried_completed = _set_completed(task_retriable_cron_retried_completed)

    task_retriable_cron_retried_failed = task_retriable_cron_failed_should_retry.model_copy(deep=True)
    task_retriable_cron_retried_failed = _set_failed(task_retriable_cron_retried_failed)

    tasks = {
        "new": task_new,
        "completed": task_completed,
        "failed": task_failed,
        "scheduled": task_scheduled,
        "scheduled_completed": task_scheduled_completed,
        "scheduled_failed": task_scheduled_failed,
        "cron_new": task_cron_new,
        "cron_completed": task_cron_completed,
        "cron_failed": task_cron_failed,
        "retriable_new": task_retriable_new,
        "retriable_completed": task_retriable_completed,
        "retriable_failed_should_retry": task_retriable_failed_should_retry,
        "retriable_retried_completed": task_retriable_retried_completed,
        "retriable_retried_failed": task_retriable_retried_failed,
        "retriable_scheduled": task_retriable_scheduled,
        "retriable_scheduled_completed": task_retriable_scheduled_completed,
        "retriable_scheduled_failed_should_retry": task_retriable_scheduled_failed_should_retry,
        "retriable_scheduled_retried_completed": task_retriable_scheduled_retried_completed,
        "retriable_scheduled_retried_failed": task_retriable_scheduled_retried_failed,
        "retriable_cron_new": task_retriable_cron_new,
        "retriable_cron_completed": task_retriable_cron_completed,
        "retriable_cron_failed_should_retry": task_retriable_cron_failed_should_retry,
        "retriable_cron_retried_completed": task_retriable_cron_retried_completed,
        "retriable_cron_retried_failed": task_retriable_cron_retried_failed,
    }

    return {k: _apply_ttl_defaults_to_data(v.model_dump(mode="json")) for k, v in tasks.items()}


async def test_require_manual_connect(task_dict: dict, backend: Backend):
    assert backend.is_connected is False

    with pytest.raises(BackendError):
        await backend.append(Q, [task_dict])


async def test_connect_and_disconnect(backend: Backend):
    assert backend.is_connected is False
    await backend.connect()
    assert backend.is_connected is True
    await backend.disconnect()
    assert backend.is_connected is False


async def test_append(task_dict: dict, backend: Backend):
    await backend.connect()

    assert await backend.size(Q) == 0

    assert await backend.append(Q, [task_dict]) == [True]

    assert await backend.size(Q) == 1
    assert await backend.size("different_queue") == 0


async def test_append_bulk(backend: Backend):
    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))

    await backend.connect()
    assert await backend.append(Q, [t1, t2]) == [True, True]

    assert await backend.size(Q) == 2
    assert await backend.size("different_queue") == 0


async def test_pop(backend: Backend):
    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(3, 4).model_dump(mode="json"))
    t3 = _apply_ttl_defaults_to_data(simple_async_task(5, 6).model_dump(mode="json"))
    t4 = _apply_ttl_defaults_to_data(simple_async_task(7, 8).model_dump(mode="json"))

    await backend.connect()
    assert await backend.append(Q, [t1, t2, t3, t4]) == [True, True, True, True]

    assert await backend.size(Q) == 4
    assert await backend.size("different_queue") == 0

    assert await backend.pop("different-queue") == []
    assert await backend.pop("different-queue", limit=10) == []
    assert await backend.pop("different-queue", limit=10, timeout=0.01) == []

    assert await backend.pop(Q) == [t1]
    assert await backend.pop(Q, limit=2) == [t2, t3]
    assert await backend.pop(Q, limit=3, timeout=0.01) == [t4]


async def test_pop_sub_millisecond_timeout(backend: Backend):
    await backend.connect()

    # a timeout below 1 ms must not turn into BLOCK 0, which blocks forever
    assert await asyncio.wait_for(backend.pop(Q, timeout=0.0004), timeout=2) == []


async def test_pop_skips_undecodable_entries(backend: Backend):
    if not isinstance(backend, RedisBackend):
        pytest.skip(reason="only the redis backend stores raw stream entries")

    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(3, 4).model_dump(mode="json"))

    await backend.connect()
    pending_key = backend._pending_tasks_key(Q)

    assert await backend.append(Q, [t1]) == [True]
    await backend.client.xadd(pending_key, {"data": "{not json"})
    await backend.client.xadd(pending_key, {"other": "missing data field"})
    await backend.client.xadd(pending_key, {"data": '{"id": []}'})
    assert await backend.append(Q, [t2]) == [True]
    assert await backend.size(Q) == 5

    # both valid tasks come back, the bad entries are acked and deleted
    assert await backend.pop(Q, limit=10) == [t1, t2]
    assert await backend.size(Q) == 2
    pending = await backend.client.xpending(pending_key, backend.consumer_group)
    assert pending["pending"] == 2

    # the valid tasks are tracked and can be finished as usual
    await backend.acknowledge(Q, [t1["id"], t2["id"]])
    assert await backend.size(Q) == 0
    assert await backend.pop(Q, limit=10) == []


async def test_get_stale_messages_skips_undecodable_entries(backend: Backend):
    if not isinstance(backend, RedisBackend):
        pytest.skip(reason="only the redis backend stores raw stream entries")

    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(3, 4).model_dump(mode="json"))

    await backend.connect()
    pending_key = backend._pending_tasks_key(Q)

    assert await backend.append(Q, [t1]) == [True]
    await backend.client.xadd(pending_key, {"data": "{not json"})
    await backend.client.xadd(pending_key, {"data": '{"id": []}'})
    assert await backend.append(Q, [t2]) == [True]

    # deliver everything to a consumer that then "crashes"
    await backend.client.xreadgroup(backend.consumer_group, "crashed-consumer", {pending_key: ">"}, count=10)
    await asyncio.sleep(0.05)

    worker = RedisBackend(url=backend.url, consumer_group=backend.consumer_group)
    await worker.connect()
    try:
        assert await worker.get_stale_messages(Q, min_idle_ms=1) == [t1, t2]
        assert await worker.size(Q) == 2
        pending = await worker.client.xpending(pending_key, worker.consumer_group)
        assert pending["pending"] == 2

        # a second sweep must not trip over anything
        await asyncio.sleep(0.05)
        assert await worker.get_stale_messages(Q, min_idle_ms=1) == [t1, t2]
    finally:
        await worker.disconnect()


async def _xgroup_create_calls(backend: RedisBackend) -> int:
    stats = await backend.client.info("commandstats")
    return int(stats.get("cmdstat_xgroup|create", {}).get("calls", 0))


async def test_consumer_group_creation_is_cached(backend: Backend):
    if not isinstance(backend, RedisBackend):
        pytest.skip(reason="only the redis backend uses consumer groups")

    await backend.connect()
    other = RedisBackend(url=backend.url, consumer_group=backend.consumer_group)
    await other.connect()
    try:
        # the first backend creates the group, the second one gets BUSYGROUP
        await backend.pop(Q, timeout=0.01)
        await other.pop(Q, timeout=0.01)

        before = await _xgroup_create_calls(other)
        for _ in range(5):
            await other.pop(Q, timeout=0.01)
            await backend.pop(Q, timeout=0.01)
        assert await _xgroup_create_calls(other) == before
    finally:
        await other.disconnect()


async def test_consumer_group_creation_reports_errors(backend: Backend):
    if not isinstance(backend, RedisBackend):
        pytest.skip(reason="only the redis backend uses consumer groups")

    await backend.connect()
    await backend.client.set(backend._pending_tasks_key(Q), "not a stream")

    with pytest.raises(BackendError, match="WRONGTYPE"):
        await backend.get_pending(Q)


async def test_finished_stream_has_no_consumer_group(backend: Backend):
    if not isinstance(backend, RedisBackend):
        pytest.skip(reason="only the redis backend uses consumer groups")

    t = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t["finished_at"] = datetime.now(timezone.utc).isoformat()

    await backend.connect()
    assert await backend.store_result(Q, t)

    # nothing reads the finished stream through a group
    assert await backend.client.xinfo_groups(backend._finished_tasks_key(Q)) == []
    assert (await backend.get_results(Q, [t["id"]], timeout=0.01))[t["id"]]["id"] == t["id"]


async def test_get_pending(backend: Backend):
    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(3, 4).model_dump(mode="json"))
    t3 = _apply_ttl_defaults_to_data(simple_async_task(5, 6).model_dump(mode="json"))
    t4 = _apply_ttl_defaults_to_data(simple_async_task(7, 8).model_dump(mode="json"))

    await backend.connect()
    assert await backend.append(Q, [t1, t2, t3, t4]) == [True, True, True, True]

    assert await backend.get_pending(Q) == [t1]
    assert await backend.get_pending(Q, count=2) == [t1, t2]
    assert await backend.get_pending(Q, count=50) == [t1, t2, t3, t4]

    assert await backend.get_pending("different-queue") == []
    assert await backend.get_pending("different-queue", count=2) == []
    assert await backend.get_pending("different-queue", count=50) == []


async def test_clear(backend: Backend):
    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(3, 4).model_dump(mode="json"))
    t3 = _apply_ttl_defaults_to_data(simple_async_task(5, 6).model_dump(mode="json"))
    t4 = _apply_ttl_defaults_to_data(simple_async_task(7, 8).model_dump(mode="json"))

    await backend.connect()
    assert await backend.append(Q, [t1, t2, t3, t4]) == [True, True, True, True]

    assert await backend.size(Q) == 4
    assert await backend.size("different-queue") == 0

    assert await backend.clear(Q) == 4
    assert await backend.clear("different-queue") == 0

    assert await backend.clear(Q) == 0
    assert await backend.clear("different-queue") == 0

    assert await backend.size(Q) == 0
    assert await backend.size("different-queue") == 0

    assert await backend.pop(Q) == []
    assert await backend.pop("different-queue") == []


async def test_get_tasks(datetime_now: datetime, tasks: dict[str, dict], backend: Backend):
    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(3, 4).model_dump(mode="json"))
    t3 = _apply_ttl_defaults_to_data(simple_async_task(5, 6).model_dump(mode="json"))
    t4 = _apply_ttl_defaults_to_data(simple_async_task(7, 8).model_dump(mode="json"))

    await backend.connect()
    assert await backend.append(Q, [tasks["new"]]) == [True]
    assert await backend.pop(Q) == [tasks["new"]]
    assert await backend.store_result(Q, tasks["completed"])

    assert await backend.append(Q, [t1, t2]) == [True, True]
    assert await backend.append("different-queue", [t4]) == [True]

    assert await backend.schedule(Q, t3, at=datetime_now, unique=False)

    assert await backend.size(Q) == 2
    assert await backend.size("different-queue") == 1

    assert await backend.get_tasks(Q, [t1["id"]]) == {t1["id"]: t1}
    assert await backend.get_tasks(Q, [t2["id"]]) == {t2["id"]: t2}
    assert await backend.get_tasks(Q, [t3["id"]]) == {t3["id"]: t3}

    assert await backend.get_tasks(Q, [t1["id"], t2["id"], t3["id"]]) == {t1["id"]: t1, t2["id"]: t2, t3["id"]: t3}

    assert await backend.get_tasks(Q, [str(t4["id"])]) == {}
    assert await backend.get_tasks(Q, [str(tasks["completed"]["id"])]) == {tasks["completed"]["id"]: tasks["completed"]}

    assert await backend.get_tasks("different-queue", [t1["id"]]) == {}
    assert await backend.get_tasks("different-queue", [t2["id"]]) == {}
    assert await backend.get_tasks("different-queue", [t3["id"]]) == {}
    assert await backend.get_tasks("different-queue", [str(t4["id"])]) == {t4["id"]: t4}
    assert await backend.get_tasks("different-queue", [str(tasks["completed"]["id"])]) == {}

    assert await backend.get_tasks("x", [t1["id"]]) == {}
    assert await backend.get_tasks("x", [t2["id"]]) == {}
    assert await backend.get_tasks("x", [t3["id"]]) == {}
    assert await backend.get_tasks("x", [str(t4["id"])]) == {}
    assert await backend.get_tasks("x", [str(tasks["completed"]["id"])]) == {}


async def test_get_all_tasks(datetime_now: datetime, tasks: dict[str, dict], backend: Backend):
    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(3, 4).model_dump(mode="json"))
    t3 = _apply_ttl_defaults_to_data(simple_async_task(5, 6).model_dump(mode="json"))
    t4 = _apply_ttl_defaults_to_data(simple_async_task(7, 8).model_dump(mode="json"))

    await backend.connect()
    assert await backend.append(Q, [tasks["new"]]) == [True]
    assert await backend.pop(Q) == [tasks["new"]]
    assert await backend.store_result(Q, tasks["completed"])

    assert await backend.schedule(Q, t3, at=datetime_now)

    assert await backend.append(Q, [t1, t2]) == [True, True]
    assert await backend.append("different-queue", [t4]) == [True]

    assert await backend.size(Q) == 2
    assert await backend.size("different-queue") == 1

    _tasks = await backend.get_all_tasks(Q)
    assert t1 in _tasks
    assert t2 in _tasks
    assert t3 in _tasks
    assert tasks["completed"] in _tasks

    assert await backend.get_all_tasks("different-queue") == [t4]

    assert await backend.get_stats(Q) == {"completed": 1, "pending": 2, "scheduled": 1}


async def test_list_queues(datetime_now: datetime, tasks: dict[str, dict], backend: Backend):
    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(3, 4).model_dump(mode="json"))
    t3 = _apply_ttl_defaults_to_data(simple_async_task(5, 6).model_dump(mode="json"))
    t4 = _apply_ttl_defaults_to_data(simple_async_task(7, 8).model_dump(mode="json"))

    await backend.connect()
    assert await backend.append(Q, [tasks["new"]]) == [True]
    assert await backend.pop(Q) == [tasks["new"]]
    assert await backend.store_result(Q, tasks["completed"])

    assert await backend.schedule(Q, t3, at=datetime_now)

    assert await backend.append(Q, [t1, t2]) == [True, True]
    assert await backend.append("different-queue", [t4]) == [True]

    assert await backend.size(Q) == 2
    assert await backend.size("different-queue") == 1

    assert await backend.list_queues() == {Q: 2, "different-queue": 1}


async def test_get_scheduled(datetime_now: datetime, backend: Backend):
    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(3, 4).model_dump(mode="json"))

    await backend.connect()
    assert await backend.schedule(Q, t1, at=datetime_now)
    assert await backend.schedule(Q, t2, at=datetime_now)

    tasks = await backend.get_scheduled(Q)
    assert len(tasks) == 2
    assert t1 in tasks
    assert t2 in tasks
    assert await backend.get_scheduled("different-queue") == []


@pytest.mark.slow
class TestGetResults:
    async def _setup_append(self, task_data: dict, backend: Backend):
        await backend.connect()
        assert await backend.size(Q) == 0
        assert await backend.append(Q, [task_data]) == [True]
        assert await backend.size(Q) == 1

    async def _setup_schedule(self, task_data: dict, backend: Backend, create_task: bool = True):
        if create_task:
            await backend.connect()

        assert await backend.size(Q) == 0

        assert await backend.schedule(Q, task_data, at=TypeAdapter(datetime).validate_python(task_data["scheduled_at"]), unique=create_task)
        assert await backend.size(Q) == 0
        ret = await backend.pop_scheduled(Q, datetime.now(timezone.utc))
        assert await backend.size(Q) == 0
        assert await backend.append(Q, [ret[0]], False)
        assert await backend.size(Q) == 1

    async def _setup_processing(self, task_data: dict, backend: Backend):
        await self._setup_append(task_data, backend)
        assert await backend.size(Q) == 1
        _tasks = await backend.pop(Q)
        assert _tasks and _tasks[0]
        # assert await backend.size(Q) == 0  # ! FIXME (redis)
        return _tasks[0]

    async def _setup_schedule_processing(self, task_data: dict, backend: Backend, create_task: bool = True):
        await self._setup_schedule(task_data, backend, create_task=create_task)
        assert await backend.size(Q) == 1
        _tasks = await backend.pop(Q)
        assert _tasks and _tasks[0]
        # assert await backend.size(Q) == 0  # ! FIXME (redis)
        return _tasks[0]

    def _simulate_processing(self, task_data: dict, backend: Backend):
        async def processing():
            await asyncio.sleep(1.0 if IS_CI else 0.1)
            await backend.store_result(Q, task_data)

        return asyncio.create_task(processing())

    async def test_new(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_append(tasks["new"], backend)

        results = await backend.get_results(Q, [str(tasks["new"]["id"])])
        assert results == {}

    async def test_new_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_append(tasks["new"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["new"]["id"])], timeout=.01)

    async def test_completed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["new"], backend)
        await backend.store_result(Q, tasks["completed"])

        results = await backend.get_results(Q, [str(tasks["new"]["id"])])
        assert results
        assert results[str(tasks["completed"]["id"])] == tasks["completed"]

    async def test_completed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["new"], backend)
        self._simulate_processing(tasks["completed"], backend)

        # timeout sooner than processing, must fail
        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["new"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["new"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["completed"]["id"])] == tasks["completed"]

    async def test_failed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["new"], backend)
        await backend.store_result(Q, tasks["failed"])

        results = await backend.get_results(Q, [str(tasks["new"]["id"])])
        assert results
        assert results[str(tasks["failed"]["id"])] == tasks["failed"]

    async def test_failed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["new"], backend)
        self._simulate_processing(tasks["failed"], backend)

        # timeout sooner than processing, must fail
        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["new"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["new"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["failed"]["id"])] == tasks["failed"]

    async def test_scheduled(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule(tasks["scheduled"], backend)

        results = await backend.get_results(Q, [str(tasks["scheduled"]["id"])])
        assert results == {}

    async def test_scheduled_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule(tasks["scheduled"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["scheduled"]["id"])], timeout=.01)

    async def test_scheduled_completed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["scheduled"], backend)
        await backend.store_result(Q, tasks["scheduled_completed"])

        results = await backend.get_results(Q, [str(tasks["scheduled"]["id"])])
        assert results
        assert results[str(tasks["scheduled_completed"]["id"])] == tasks["scheduled_completed"]

    async def test_scheduled_completed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["scheduled"], backend)
        self._simulate_processing(tasks["scheduled_completed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["scheduled"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["scheduled"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["scheduled_completed"]["id"])] == tasks["scheduled_completed"]

    async def test_scheduled_failed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["scheduled"], backend)
        await backend.store_result(Q, tasks["scheduled_failed"])

        results = await backend.get_results(Q, [str(tasks["scheduled"]["id"])])
        assert results
        assert results[str(tasks["scheduled_failed"]["id"])] == tasks["scheduled_failed"]

    async def test_scheduled_failed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["scheduled"], backend)
        self._simulate_processing(tasks["scheduled_failed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["scheduled"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["scheduled"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["scheduled_failed"]["id"])] == tasks["scheduled_failed"]

    async def test_cron_new(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule(tasks["cron_new"], backend)

        results = await backend.get_results(Q, [str(tasks["cron_new"]["id"])])
        assert results == {}

    async def test_cron_new_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule(tasks["cron_new"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["cron_new"]["id"])], timeout=.01)

    async def test_cron_completed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["cron_new"], backend)
        await backend.store_result(Q, tasks["cron_completed"])

        results = await backend.get_results(Q, [str(tasks["cron_new"]["id"])])
        assert results
        assert results[str(tasks["cron_completed"]["id"])] == tasks["cron_completed"]

    async def test_cron_completed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["cron_new"], backend)
        self._simulate_processing(tasks["cron_completed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["cron_new"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["cron_new"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["cron_completed"]["id"])] == tasks["cron_completed"]

    async def test_cron_failed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["cron_new"], backend)
        await backend.store_result(Q, tasks["cron_failed"])

        results = await backend.get_results(Q, [str(tasks["cron_new"]["id"])])
        assert results
        assert results[str(tasks["cron_failed"]["id"])] == tasks["cron_failed"]

    async def test_cron_failed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["cron_new"], backend)
        self._simulate_processing(tasks["cron_failed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["cron_new"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["cron_new"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["cron_failed"]["id"])] == tasks["cron_failed"]

    async def test_retriable_new(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_append(tasks["retriable_new"], backend)

        results = await backend.get_results(Q, [str(tasks["retriable_new"]["id"])])
        assert results == {}

    async def test_retriable_new_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_append(tasks["retriable_new"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_new"]["id"])], timeout=.01)

    async def test_retriable_completed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["retriable_new"], backend)
        await backend.store_result(Q, tasks["retriable_completed"])

        results = await backend.get_results(Q, [str(tasks["retriable_new"]["id"])])
        assert results
        assert results[str(tasks["retriable_completed"]["id"])] == tasks["retriable_completed"]

    async def test_retriable_completed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["retriable_new"], backend)
        self._simulate_processing(tasks["retriable_completed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_new"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["retriable_new"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["retriable_completed"]["id"])] == tasks["retriable_completed"]

    async def test_retriable_failed_should_retry(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["retriable_new"], backend)
        await backend.store_result(Q, tasks["retriable_failed_should_retry"])
        await self._setup_schedule(tasks["retriable_failed_should_retry"], backend, create_task=False)

        results = await backend.get_results(Q, [str(tasks["retriable_new"]["id"])])
        assert results == {}

    async def test_retriable_failed_should_retry_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["retriable_new"], backend)
        await backend.store_result(Q, tasks["retriable_failed_should_retry"])
        await self._setup_schedule(tasks["retriable_failed_should_retry"], backend, create_task=False)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_new"]["id"])], timeout=.01)

    async def test_retriable_retried_completed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["retriable_new"], backend)
        await backend.store_result(Q, tasks["retriable_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_failed_should_retry"], backend, create_task=False)
        await backend.store_result(Q, tasks["retriable_retried_completed"])

        results = await backend.get_results(Q, [str(tasks["retriable_new"]["id"])])
        assert results
        assert results[str(tasks["retriable_retried_completed"]["id"])] == tasks["retriable_retried_completed"]

    async def test_retriable_retried_completed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["retriable_new"], backend)
        await backend.store_result(Q, tasks["retriable_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_failed_should_retry"], backend, create_task=False)
        self._simulate_processing(tasks["retriable_retried_completed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_new"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["retriable_new"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["retriable_retried_completed"]["id"])] == tasks["retriable_retried_completed"]

    async def test_retriable_retried_failed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["retriable_new"], backend)
        await backend.store_result(Q, tasks["retriable_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_failed_should_retry"], backend, create_task=False)
        await backend.store_result(Q, tasks["retriable_retried_failed"])

        results = await backend.get_results(Q, [str(tasks["retriable_new"]["id"])])
        assert results
        assert results[str(tasks["retriable_retried_failed"]["id"])] == tasks["retriable_retried_failed"]

    async def test_retriable_retried_failed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_processing(tasks["retriable_new"], backend)
        await backend.store_result(Q, tasks["retriable_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_failed_should_retry"], backend, create_task=False)
        self._simulate_processing(tasks["retriable_retried_failed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_new"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["retriable_new"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["retriable_retried_failed"]["id"])] == tasks["retriable_retried_failed"]

    async def test_retriable_scheduled(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule(tasks["retriable_scheduled"], backend)

        results = await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])])
        assert results == {}

    async def test_retriable_scheduled_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule(tasks["retriable_scheduled"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])], timeout=.01)

    async def test_retriable_scheduled_completed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_scheduled"], backend)
        await backend.store_result(Q, tasks["retriable_scheduled_completed"])

        results = await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])])
        assert results
        assert results[str(tasks["retriable_scheduled_completed"]["id"])] == tasks["retriable_scheduled_completed"]

    async def test_retriable_scheduled_completed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_scheduled"], backend)
        self._simulate_processing(tasks["retriable_scheduled_completed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["retriable_scheduled_completed"]["id"])] == tasks["retriable_scheduled_completed"]

    async def test_retriable_scheduled_failed_should_retry(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_scheduled"], backend)
        await backend.store_result(Q, tasks["retriable_scheduled_failed_should_retry"])
        await self._setup_schedule(tasks["retriable_scheduled_failed_should_retry"], backend, create_task=False)

        results = await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])])
        assert results == {}

    async def test_retriable_scheduled_failed_should_retry_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_scheduled"], backend)
        await backend.store_result(Q, tasks["retriable_scheduled_failed_should_retry"])
        await self._setup_schedule(tasks["retriable_scheduled_failed_should_retry"], backend, create_task=False)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])], timeout=.01)

    async def test_retriable_scheduled_retried_completed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_scheduled"], backend)
        await backend.store_result(Q, tasks["retriable_scheduled_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_scheduled_failed_should_retry"], backend, create_task=False)
        await backend.store_result(Q, tasks["retriable_scheduled_retried_completed"])

        results = await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])])
        assert results
        assert results[str(tasks["retriable_scheduled_retried_completed"]["id"])] == tasks["retriable_scheduled_retried_completed"]

    async def test_retriable_scheduled_retried_completed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_scheduled"], backend)
        await backend.store_result(Q, tasks["retriable_scheduled_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_scheduled_failed_should_retry"], backend, create_task=False)
        self._simulate_processing(tasks["retriable_scheduled_retried_completed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])], timeout=2.0 if IS_CI else .1)
        assert results
        assert results[str(tasks["retriable_scheduled_retried_completed"]["id"])] == tasks["retriable_scheduled_retried_completed"]

    async def test_retriable_scheduled_retried_failed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_scheduled"], backend)
        await backend.store_result(Q, tasks["retriable_scheduled_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_scheduled_failed_should_retry"], backend, create_task=False)
        await backend.store_result(Q, tasks["retriable_scheduled_retried_failed"])

        results = await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])])
        assert results
        assert results[str(tasks["retriable_scheduled_retried_failed"]["id"])] == tasks["retriable_scheduled_retried_failed"]

    async def test_retriable_scheduled_retried_failed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_scheduled"], backend)
        await backend.store_result(Q, tasks["retriable_scheduled_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_scheduled_failed_should_retry"], backend, create_task=False)
        self._simulate_processing(tasks["retriable_scheduled_retried_failed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["retriable_scheduled"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["retriable_scheduled_retried_failed"]["id"])] == tasks["retriable_scheduled_retried_failed"]

    async def test_retriable_cron_new(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule(tasks["retriable_cron_new"], backend)

        results = await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])])
        assert results == {}

    async def test_retriable_cron_new_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule(tasks["retriable_cron_new"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])], timeout=.01)

    async def test_retriable_cron_completed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_cron_new"], backend)
        await backend.store_result(Q, tasks["retriable_cron_completed"])

        results = await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])])
        assert results
        assert results[str(tasks["retriable_cron_completed"]["id"])] == tasks["retriable_cron_completed"]

    async def test_retriable_cron_completed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_cron_new"], backend)
        self._simulate_processing(tasks["retriable_cron_completed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["retriable_cron_completed"]["id"])] == tasks["retriable_cron_completed"]

    async def test_retriable_cron_failed_should_retry(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_cron_new"], backend)
        await backend.store_result(Q, tasks["retriable_cron_failed_should_retry"])
        await self._setup_schedule(tasks["retriable_cron_failed_should_retry"], backend, create_task=False)

        results = await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])])
        assert results == {}

    async def test_retriable_cron_failed_should_retry_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_cron_new"], backend)
        await backend.store_result(Q, tasks["retriable_cron_failed_should_retry"])
        await self._setup_schedule(tasks["retriable_cron_failed_should_retry"], backend, create_task=False)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])], timeout=.01)

    async def test_retriable_cron_retried_completed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_cron_new"], backend)
        await backend.store_result(Q, tasks["retriable_cron_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_cron_failed_should_retry"], backend, create_task=False)
        await backend.store_result(Q, tasks["retriable_cron_retried_completed"])

        results = await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])])
        assert results
        assert results[str(tasks["retriable_cron_retried_completed"]["id"])] == tasks["retriable_cron_retried_completed"]

    async def test_retriable_cron_retried_completed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_cron_new"], backend)
        await backend.store_result(Q, tasks["retriable_cron_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_cron_failed_should_retry"], backend, create_task=False)
        self._simulate_processing(tasks["retriable_cron_retried_completed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])], timeout=2.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["retriable_cron_retried_completed"]["id"])] == tasks["retriable_cron_retried_completed"]

    async def test_retriable_cron_retried_failed(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_cron_new"], backend)
        await backend.store_result(Q, tasks["retriable_cron_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_cron_failed_should_retry"], backend, create_task=False)
        await backend.store_result(Q, tasks["retriable_cron_retried_failed"])

        results = await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])])
        assert results
        assert results[str(tasks["retriable_cron_retried_failed"]["id"])] == tasks["retriable_cron_retried_failed"]

    async def test_retriable_cron_retried_failed_w_timeout(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_cron_new"], backend)
        await backend.store_result(Q, tasks["retriable_cron_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_cron_failed_should_retry"], backend, create_task=False)
        self._simulate_processing(tasks["retriable_cron_retried_failed"], backend)

        with pytest.raises(TimeoutError):
            await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])], timeout=.01)

        results = await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])], timeout=02.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["retriable_cron_retried_failed"]["id"])] == tasks["retriable_cron_retried_failed"]

    async def test_retriable_cron_retried_failed_w_timeout_weird(self, tasks: dict[str, dict], backend: Backend):
        await self._setup_schedule_processing(tasks["retriable_cron_new"], backend)
        await backend.store_result(Q, tasks["retriable_cron_failed_should_retry"])
        await self._setup_schedule_processing(tasks["retriable_cron_failed_should_retry"], backend, create_task=False)
        self._simulate_processing(tasks["retriable_cron_retried_failed"], backend)

        results = await backend.get_results(Q, [str(tasks["retriable_cron_new"]["id"])], timeout=02.0 if IS_CI else .2)
        assert results
        assert results[str(tasks["retriable_cron_retried_failed"]["id"])] == tasks["retriable_cron_retried_failed"]


async def test_get_results(task_dict: dict, backend: Backend):
    await backend.connect()

    assert await backend.size(Q) == 0
    assert await backend.append(Q, [task_dict]) == [True]
    assert await backend.size(Q) == 1

    popped_tasks = await backend.pop(Q)
    popped_task = popped_tasks[0].copy()
    assert task_dict == popped_task

    # modify task to a completed task
    popped_task |= {"completed": True, "result": 3, "finished_at": datetime.now(timezone.utc).isoformat()}
    success = await backend.store_result(Q, popped_task)
    assert success

    result = await backend.get_results(Q, [task_dict['id']])
    assert result


async def test_get_results_batch(backend: Backend):
    await backend.connect()

    t1 = _apply_ttl_defaults_to_data(simple_async_task(1, 2).model_dump(mode="json"))
    t2 = _apply_ttl_defaults_to_data(simple_async_task(3, 4).model_dump(mode="json"))

    assert await backend.size(Q) == 0
    assert await backend.append(Q, [t1, t2]) == [True, True]
    assert await backend.size(Q) == 2

    popped_tasks = await backend.pop(Q, limit=2)
    pt1 = popped_tasks[0].copy()
    pt2 = popped_tasks[1].copy()
    assert t1 == pt1
    assert t2 == pt2

    # modify task to a completed task
    pt1 |= {"completed": True, "result": 3, "finished_at": datetime.now(timezone.utc).isoformat()}
    pt2 |= {"completed": True, "result": 7, "finished_at": datetime.now(timezone.utc).isoformat()}
    assert await backend.store_result(Q, pt1) is True
    assert await backend.store_result(Q, pt2) is True

    assert await backend.get_results(Q, [t1['id'], t2['id']]) == {pt1["id"]: pt1, pt2["id"]: pt2}


async def test_get_results_non_existent_task(task_dict: dict, backend: Backend):
    await backend.connect()

    assert await backend.size(Q) == 0

    assert await backend.get_results(Q, [task_dict['id']]) == {}


async def test_get_results_timeout(backend: Backend):
    await backend.connect()

    with pytest.raises(TimeoutError, match="Did not complete within 0.1 seconds"):
        await backend.get_results(Q, ["random-id"], timeout=0.1)


@pytest.mark.parametrize("method_name", ["get_results", "get_workflow_results"])
async def test_sub_millisecond_result_timeout(method_name: str, backend: Backend):
    await backend.connect()

    with pytest.raises(TimeoutError, match="Did not complete within 0.0001 seconds"):
        await asyncio.wait_for(
            getattr(backend, method_name)(Q, ["random-id"], timeout=0.0001),
            timeout=1,
        )


async def test_cron(backend: Backend):
    _task_cron = TaskFactory.create_cron_from_task(simple_async_task(1, 2), "* * * * *")

    deterministic_id = str(_task_cron.deterministic_id)
    cron_data = _task_cron.model_dump(mode="json")

    await backend.connect()
    assert await backend.add_cron(Q, deterministic_id, cron_data) is True
    assert await backend.add_cron(Q, deterministic_id, cron_data) is False

    assert await backend.get_crons(Q) == [cron_data]
    assert await backend.get_crons("different-queue") == []

    assert await backend.delete_cron("different-queue", deterministic_id) is False
    assert await backend.delete_cron(Q, deterministic_id) is True
    assert await backend.delete_cron(Q, deterministic_id) is False

    assert await backend.get_crons(Q) == []
    assert await backend.get_crons("different-queue") == []


async def test_store_and_get_workflow(backend: Backend):
    wf = {"id": "wf-1", "task_order": ["t1", "t2"], "completed": False, "error": None}

    await backend.connect()
    assert await backend.store_workflow(Q, wf) is True

    result = await backend.get_workflows(Q, ["wf-1"])
    assert result == {"wf-1": wf}

    assert await backend.get_workflows(Q, ["nonexistent"]) == {}
    assert await backend.get_workflows("different-queue", ["wf-1"]) == {}
    assert await backend.get_workflows(Q, []) == {}


async def test_get_all_workflows(backend: Backend):
    wf1 = {"id": "wf-1", "task_order": ["t1"], "completed": False, "error": None}
    wf2 = {"id": "wf-2", "task_order": ["t2"], "completed": False, "error": None}
    wf3 = {"id": "wf-3", "task_order": [], "completed": True, "error": None}

    await backend.connect()
    assert await backend.store_workflow(Q, wf1) is True
    assert await backend.store_workflow(Q, wf2) is True
    assert await backend.store_workflow(Q, wf3) is True

    workflows = await backend.get_all_workflows(Q)
    assert len(workflows) == 3
    assert wf1 in workflows
    assert wf2 in workflows
    assert wf3 in workflows

    assert await backend.get_all_workflows("different-queue") == []


async def test_get_pending_workflows(backend: Backend):
    wf_pending = {"id": "wf-1", "task_order": ["t1"], "completed": False, "exception": None}
    wf_completed = {"id": "wf-2", "task_order": [], "completed": True, "exception": None}
    wf_error = {"id": "wf-3", "task_order": [], "completed": False, "exception": {"type": "Exception", "module": "builtins", "message": "something broke", "args": ["something broke"], "traceback": None}}

    await backend.connect()
    assert await backend.store_workflow(Q, wf_pending) is True
    assert await backend.store_workflow(Q, wf_completed) is True
    assert await backend.store_workflow(Q, wf_error) is True

    pending = await backend.get_pending_workflows(Q)
    assert len(pending) == 1
    assert pending[0] == wf_pending

    assert await backend.get_pending_workflows("different-queue") == []


async def test_delete_workflow(backend: Backend):
    wf = {"id": "wf-1", "task_order": ["t1"], "completed": False, "error": None}

    await backend.connect()
    assert await backend.store_workflow(Q, wf) is True

    assert await backend.delete_workflow(Q, "wf-1") is True
    assert await backend.delete_workflow(Q, "wf-1") is False
    assert await backend.delete_workflow("different-queue", "wf-1") is False

    assert await backend.get_workflows(Q, ["wf-1"]) == {}
    assert await backend.get_all_workflows(Q) == []


async def test_store_workflow_overwrites(backend: Backend):
    wf = {"id": "wf-1", "task_order": ["t1", "t2"], "completed": False, "error": None}
    wf_updated = {"id": "wf-1", "task_order": ["t1"], "completed": False, "error": None}

    await backend.connect()
    assert await backend.store_workflow(Q, wf) is True
    assert await backend.store_workflow(Q, wf_updated) is True

    result = await backend.get_workflows(Q, ["wf-1"])
    assert result == {"wf-1": wf_updated}


async def test_get_workflows_batch(backend: Backend):
    wf1 = {"id": "wf-1", "task_order": ["t1"], "completed": False, "error": None}
    wf2 = {"id": "wf-2", "task_order": ["t2"], "completed": False, "error": None}

    await backend.connect()
    assert await backend.store_workflow(Q, wf1) is True
    assert await backend.store_workflow(Q, wf2) is True

    result = await backend.get_workflows(Q, ["wf-1", "wf-2"])
    assert result == {"wf-1": wf1, "wf-2": wf2}

    result = await backend.get_workflows(Q, ["wf-1", "nonexistent"])
    assert result == {"wf-1": wf1}


async def test_get_workflow_results_immediate(backend: Backend):
    wf_pending = {"id": "wf-1", "task_order": [], "completed": False, "exception": None}
    wf_completed = {"id": "wf-2", "task_order": [], "completed": True, "exception": None}
    wf_error = {"id": "wf-3", "task_order": [], "completed": False, "exception": {"type": "Exception", "module": "builtins", "message": "broke", "args": ["broke"], "traceback": None}}

    await backend.connect()
    await backend.store_workflow(Q, wf_pending)
    await backend.store_workflow(Q, wf_completed)
    await backend.store_workflow(Q, wf_error)

    # negative timeout returns current results immediately
    assert await backend.get_workflow_results(Q, ["wf-1"], timeout=-1) == {}
    assert await backend.get_workflow_results(Q, ["wf-2"], timeout=-1) == {"wf-2": wf_completed}
    assert await backend.get_workflow_results(Q, ["wf-3"], timeout=-1) == {"wf-3": wf_error}

    # batch with mixed states returns only finished ones
    assert await backend.get_workflow_results(Q, ["wf-1", "wf-2", "wf-3"], timeout=-1) == {"wf-2": wf_completed, "wf-3": wf_error}

    # empty input
    assert await backend.get_workflow_results(Q, [], timeout=-1) == {}


async def test_get_workflow_results_timeout(backend: Backend):
    wf = {"id": "wf-1", "task_order": [], "completed": False, "error": None}

    await backend.connect()
    await backend.store_workflow(Q, wf)

    with pytest.raises(TimeoutError):
        await backend.get_workflow_results(Q, ["wf-1"], timeout=.01)


async def test_get_workflow_results_waits_for_finish(backend: Backend):
    wf = {"id": "wf-1", "task_order": [], "completed": False, "error": None}
    wf_finished = {"id": "wf-1", "task_order": [], "completed": True, "error": None}

    await backend.connect()
    await backend.store_workflow(Q, wf)

    async def finish_later():
        await asyncio.sleep(1.0 if IS_CI else 0.05)
        await backend.store_workflow(Q, wf_finished)

    asyncio.create_task(finish_later())

    results = await backend.get_workflow_results(Q, ["wf-1"], timeout=2.0 if IS_CI else .5)
    assert results == {"wf-1": wf_finished}
