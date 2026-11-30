import os
import signal
from collections.abc import AsyncGenerator
from datetime import datetime, timezone

import pytest
import pytest_asyncio

from sheppy import CURRENT_TASK, Queue, Task, Worker, task
from sheppy._backend.base import Backend
from sheppy._backend.memory import InMemoryBackend
from sheppy._backend.redis import RedisBackend
from sheppy._queue import _create_backend_from_url
from tests.utils import WorkerInstanceProcess

TEST_QUEUE_NAME = "pytest"
TEST_TIMEOUT_SECONDS = 30
TEST_REDIS_URL = os.getenv("SHEPPY_TEST_REDIS_URL")
BACKEND_STR = TEST_REDIS_URL or "redis://127.0.0.1:6379/5"
TEST_REDIS_URL = TEST_REDIS_URL or "redis://localhost:6379/0"


def create_redis_backend(**kwargs) -> RedisBackend:
    backend = _create_backend_from_url(TEST_REDIS_URL, kwargs)
    assert isinstance(backend, RedisBackend)
    return backend


async def flush_redis(backend: RedisBackend) -> None:
    await backend.client.flushdb()


def _fail_on_test_timeout(_signum, _frame):
    pytest.fail(f"Test timed out after {TEST_TIMEOUT_SECONDS} seconds")


@pytest.fixture(autouse=True)
def enforce_test_timeout():
    if not all(hasattr(signal, name) for name in ("SIGALRM", "ITIMER_REAL", "setitimer")):
        yield
        return

    previous_handler = signal.signal(signal.SIGALRM, _fail_on_test_timeout)
    try:
        signal.setitimer(signal.ITIMER_REAL, TEST_TIMEOUT_SECONDS)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)


@pytest.fixture
def datetime_now():
    return datetime.now(timezone.utc)


@pytest_asyncio.fixture(params=["memory", "redis"])
async def backend(request: pytest.FixtureRequest) -> AsyncGenerator[Backend, None]:

    if request.param == "memory":

        backend = InMemoryBackend(instant_processing=False)

    elif request.param == "redis":

        backend = create_redis_backend(consumer_group="pytest")
        await backend.connect()
        await flush_redis(backend)
        await backend.disconnect()

    else:
        raise NotImplementedError(f"backend {request.param} doesn't exist")

    yield backend


@pytest_asyncio.fixture
async def worker_backend(backend: Backend) -> AsyncGenerator[Backend, None]:
    if isinstance(backend, InMemoryBackend):
        # memory backend must be the same instance to access the same task data
        yield backend

    elif isinstance(backend, RedisBackend):
        worker_backend = RedisBackend(url=backend.url, consumer_group=backend.consumer_group, cluster=backend.cluster)
        yield worker_backend
        await worker_backend.disconnect()

    else:
        raise NotImplementedError("this should never happen")


@pytest_asyncio.fixture
async def worker(worker_backend: Backend) -> Worker:
    worker = Worker(TEST_QUEUE_NAME, worker_backend)
    # is needed to speed up retry logic that is being scheduled (and tests are then waiting for scheduler poll interval).
    # will be fixed once we introduce scheduler notifications instead of polling
    worker._blocking_timeout = 0.001
    worker._scheduler_polling_interval = 0.001
    worker._cron_polling_interval = 0.001

    return worker


@pytest_asyncio.fixture
async def queue(backend: Backend) -> Queue:
    return Queue(backend, TEST_QUEUE_NAME)


@pytest_asyncio.fixture(scope="function")
async def queue2():
    queue = Queue(BACKEND_STR, TEST_QUEUE_NAME)
    await queue.clear()
    yield queue
    await queue.clear()


@pytest.fixture
def worker_process_factory():
    procs: list[WorkerInstanceProcess] = []

    def _factory(queue: str | list[str] = TEST_QUEUE_NAME, backend: str = BACKEND_STR) -> WorkerInstanceProcess:
        proc = WorkerInstanceProcess(queue, backend)
        proc.start()
        procs.append(proc)
        return proc

    yield _factory

    for proc in procs:
        proc.kill()


@task(retry=2, retry_delay=0.01)
async def async_fail_once(current: Task = CURRENT_TASK) -> str:
    if current.retry_count == 0:
        raise Exception("transient error")
    return "ok"


@task(retry=2, retry_delay=0)
def sync_fail_once(current: Task = CURRENT_TASK) -> str:
    if current.retry_count == 0:
        raise Exception("transient error")
    return "ok"


@pytest.fixture(params=["async_task", "sync_task"])
def task_fail_once_fn(request):
    if request.param == "async_task":
        return async_fail_once

    if request.param == "sync_task":
        return sync_fail_once

    raise NotImplementedError


@task
async def async_task_add(x: int, y: int) -> int:
    return x + y


@task
def sync_task_add(x: int, y: int) -> int:
    return x + y


@pytest.fixture(params=["async_task", "sync_task"])
def task_add_fn(request):
    if request.param == "async_task":
        return async_task_add

    if request.param == "sync_task":
        return sync_task_add

    raise NotImplementedError


@task
async def async_task_chaining(x: int, asynchronous: bool = True) -> Task:
    return async_task_add(x, x*2) if asynchronous else sync_task_add(x, x*2)


@task
def sync_task_chaining(x: int, asynchronous: bool = True) -> Task:
    return async_task_add(x, x*2) if asynchronous else sync_task_add(x, x*2)


@pytest.fixture(params=["async_task", "sync_task"])
def task_chaining_fn(request):
    if request.param == "async_task":
        return async_task_chaining

    if request.param == "sync_task":
        return sync_task_chaining

    raise NotImplementedError


@task
async def async_task_chaining_bulk(x: int, asynchronous: bool = True) -> list[Task]:
    return [
        async_task_add(x, x*2) if asynchronous else sync_task_add(x, x*2),
        async_task_add(x, x+2) if asynchronous else sync_task_add(x, x+2)
    ]


@task
def sync_task_chaining_bulk(x: int, asynchronous: bool = True) -> list[Task]:
    return [
        async_task_add(x, x*2) if asynchronous else sync_task_add(x, x*2),
        async_task_add(x, x+2) if asynchronous else sync_task_add(x, x+2)
    ]


@pytest.fixture(params=["async_task", "sync_task"])
def task_chaining_bulk_fn(request):
    if request.param == "async_task":
        return async_task_chaining_bulk

    if request.param == "sync_task":
        return sync_task_chaining_bulk

    raise NotImplementedError


async def async_task_no_decorator(x: int, y: int) -> int:
    return x + y


def sync_task_no_decorator(x: int, y: int) -> int:
    return x + y


@pytest.fixture(params=["async_task", "sync_task"])
def task_no_decorator_fn(request):
    if request.param == "async_task":
        return async_task_no_decorator

    if request.param == "sync_task":
        return sync_task_no_decorator

    raise NotImplementedError
