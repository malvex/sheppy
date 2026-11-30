import asyncio
import contextlib
import json
import logging
from datetime import datetime, timezone
from time import time
from typing import Any, cast

try:
    import redis.asyncio as redis
    from redis import VERSION as redis_version
except ImportError as e:
    raise ImportError(
        "Redis backend requires redis package. "
        "Install it with: pip install redis"
    ) from e

from .._logging import ContextLoggerAdapter
from .._utils.task_execution import generate_unique_worker_id
from ..models import TTLValue
from .base import Backend, BackendError
from .utils import (
    apply_ttl_defaults_to_data,
    resolve_metadata_ttl,
    validate_backend_ttl,
)

# redis-py >= 8.0 types stream command responses as RESP2/RESP3 unions
# we only use RESP2 without decode_responses, so responses are always lists of tuples with
# bytes keys, and blocking reads return None on timeout
_StreamMessages = list[tuple[bytes, dict[bytes, bytes]]]  # [(message_id, fields), ...]
_XReadResult = list[tuple[bytes, _StreamMessages]] | None  # [(stream_key, messages), ...]

logger = ContextLoggerAdapter(logging.getLogger("sheppy.backend.redis"))


class RedisBackend(Backend):

    def __init__(
        self,
        url: str = "redis://127.0.0.1:6379",
        consumer_group: str = "workers",
        ttl: int | None = 30 * 24 * 60 * 60,  # 30 days
        error_ttl: TTLValue = "inherit",
        cluster: bool = False,
        **kwargs: Any
    ):
        validate_backend_ttl(ttl, error_ttl)
        self.url = url
        self.consumer_group = consumer_group
        self.consumer_name = generate_unique_worker_id("consumer")
        self.ttl = ttl
        self.error_ttl = error_ttl
        self.cluster = cluster
        self.redis_kwargs = kwargs

        self._client: redis.Redis | redis.RedisCluster | None = None
        self._pool: redis.ConnectionPool | None = None
        self._pending_messages: dict[str, tuple[str, str]] = {}  # task_id -> (queue_name, message_id)
        self._initialized_groups: set[str] = set()
        self._results_stream_ttl = 60

    async def connect(self) -> None:
        if self.cluster and redis_version[:2] < (7, 4):
            raise BackendError("Redis Cluster support requires redis>=7.4")

        try:
            connection_kwargs = {
                # redis-py >= 8.0 sets this to "5s" (was "None") which breaks blocking wait (pop(), etc)
                "socket_timeout": None,
                **self.redis_kwargs,
            }
            if self.cluster:
                self._client = redis.RedisCluster.from_url(self.url, **connection_kwargs)
            else:
                self._pool = redis.ConnectionPool.from_url(self.url, **connection_kwargs)
                self._client = redis.Redis.from_pool(self._pool)
            await self._client.ping()
        except Exception as e:
            self._client = None
            self._pool = None
            raise BackendError(f"Failed to connect to Redis: {e}") from e

    async def disconnect(self) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None
            self._pool = None
            self._pending_messages.clear()
            self._initialized_groups.clear()

    @property
    def is_connected(self) -> bool:
        return self._client is not None and (self.cluster or self._pool is not None)

    def _queue_key(self, queue_name: str, namespace: str) -> str:
        if self.cluster:
            return f"sheppy:{namespace}:{{{queue_name}}}"
        return f"sheppy:{namespace}:{queue_name}"

    def _tasks_metadata_key(self, queue_name: str) -> str:
        """Task Metadata (key prefix)"""
        return self._queue_key(queue_name, "tasks")

    def _scheduled_tasks_key(self, queue_name: str) -> str:
        """Scheduled tasks (sorted set)"""
        return self._queue_key(queue_name, "scheduled")

    def _cron_tasks_key(self, queue_name: str) -> str:
        """Cron tasks (hset)"""
        return self._queue_key(queue_name, "cron")

    def _workflows_key(self, queue_name: str) -> str:
        """Workflow metadata (hset)"""
        return self._queue_key(queue_name, "workflows:metadata")

    def _workflow_pending_index_key(self, queue_name: str) -> str:
        """Index of pending workflow IDs (set)"""
        return self._queue_key(queue_name, "workflows:pending")

    def _finished_workflows_key(self, queue_name: str) -> str:
        """Notifications about finished workflows (stream)"""
        return self._queue_key(queue_name, "workflows:finished")

    def _queues_registry_key(self) -> str:
        """Registry of all queue names and their metadata (hset)"""
        return "sheppy:_queues"

    def _pending_tasks_key(self, queue_name: str) -> str:
        """Queued tasks to be processed (stream)"""
        return self._queue_key(queue_name, "pending")

    def _pending_index_key(self, queue_name: str) -> str:
        """Index of unclaimed pending tasks: task_id -> stream message_id (hash)"""
        return self._queue_key(queue_name, "pending_ids")

    def _finished_tasks_key(self, queue_name: str) -> str:
        """Notifications about finished tasks (stream)"""
        return self._queue_key(queue_name, "finished")

    def _completed_counter_key(self, queue_name: str) -> str:
        """Cumulative count of completed tasks (string/integer)"""
        return self._queue_key(queue_name, "completed")

    def _worker_metadata_key(self, queue_name: str) -> str:
        """Worker Metadata (key prefix)"""
        return self._queue_key(queue_name, "workers")

    def _rate_limit_key(self, queue_name: str) -> str:
        return self._queue_key(queue_name, "ratelimit")

    def _sliding_window_key(self, queue_name: str, key: str) -> str:
        return f"{self._queue_key(queue_name, 'ratelimit')}:sw:{key}"

    def _rate_limit_slot_key(self, queue_name: str, key: str) -> str:
        return f"{self._queue_key(queue_name, 'ratelimit')}:slot:{key}"

    @property
    def client(self) -> redis.Redis | redis.RedisCluster:
        if not self._client:
            raise BackendError("Not connected to Redis")
        return self._client

    async def _create_tasks(self, queue_name: str, tasks: list[dict[str, Any]]) -> list[bool]:
        tasks_metadata_key = self._tasks_metadata_key(queue_name)

        try:
            async with self.client.pipeline() as pipe:
                for task in tasks:
                    pipe.set(f"{tasks_metadata_key}:{task['id']}", json.dumps(task), nx=True)
                res = await pipe.execute()
        except Exception as e:
            raise BackendError(f"Failed to create tasks: {e}") from e

        return [bool(r) for r in res]

    async def append(self, queue_name: str, tasks: list[dict[str, Any]], unique: bool = True) -> list[bool]:
        """Add new tasks to be processed."""
        tasks = [apply_ttl_defaults_to_data(task, ttl=self.ttl, error_ttl=self.error_ttl) for task in tasks]
        tasks_metadata_key = self._tasks_metadata_key(queue_name)
        pending_tasks_key = self._pending_tasks_key(queue_name)

        await self._ensure_consumer_group(pending_tasks_key)

        if unique:
            success = await self._create_tasks(queue_name, tasks)
            to_queue = [t for i, t in enumerate(tasks) if success[i]]
        else:
            success = [True] * len(tasks)
            to_queue = tasks

        try:
            async with self.client.pipeline(transaction=False) as pipe:
                pipe.hsetnx(self._queues_registry_key(), queue_name, "{}")
                xadd_positions = []

                for t in to_queue:
                    _task_data = json.dumps(t)

                    if not unique:
                        pipe.set(f"{tasks_metadata_key}:{t['id']}", _task_data)

                    # add to pending stream
                    xadd_positions.append(len(pipe))
                    pipe.xadd(pending_tasks_key, {"data": _task_data})

                res = await pipe.execute()
        except Exception as e:
            raise BackendError(f"Failed to enqueue task: {e}") from e

        # record stream message ids in the pending index (used by cancel())
        if to_queue:
            mapping = {}
            for t, pos in zip(to_queue, xadd_positions, strict=True):
                message_id = res[pos]
                mapping[t["id"]] = message_id.decode() if isinstance(message_id, bytes) else message_id
            await self.client.hset(self._pending_index_key(queue_name), mapping=mapping)

        return success

    async def pop(self, queue_name: str, limit: int = 1, timeout: float | None = None) -> list[dict[str, Any]]:
        """Get next tasks to process. Used primarily by workers."""
        pending_tasks_key = self._pending_tasks_key(queue_name)

        await self._ensure_consumer_group(pending_tasks_key)

        try:
            result = cast(_XReadResult, await self.client.xreadgroup(
                groupname=self.consumer_group,
                consumername=self.consumer_name,
                streams={pending_tasks_key: ">"},  # ">" means only new messages (not delivered to other consumers)
                count=limit,
                block=None if timeout is None or timeout == 0 else max(1, int(timeout * 1000))
            ))

            if not result:
                return []

            messages = result[0][1]  # [['stream-name', [(message_id, dict_data)]]]

            if not messages:
                return []

            tasks = await self._decode_messages(queue_name, messages)

            if tasks:
                await self.client.hdel(self._pending_index_key(queue_name), *[t["id"] for t in tasks])

            return tasks

        except Exception as e:
            raise BackendError(f"Failed to dequeue task: {e}") from e

    async def get_pending(self, queue_name: str, count: int = 1) -> list[dict[str, Any]]:
        pending_tasks_key = self._pending_tasks_key(queue_name)

        await self._ensure_consumer_group(pending_tasks_key)

        messages = cast(_StreamMessages, await self.client.xrange(pending_tasks_key, count=count))

        return [json.loads(fields[b"data"]) for _message_id, fields in messages]

    async def size(self, queue_name: str) -> int:
        pending_tasks_key = self._pending_tasks_key(queue_name)

        await self._ensure_consumer_group(pending_tasks_key)

        return int(await self.client.xlen(pending_tasks_key))

    async def clear(self, queue_name: str) -> int:
        tasks_metadata_key = self._tasks_metadata_key(queue_name)
        pending_tasks_key = self._pending_tasks_key(queue_name)
        scheduled_key = self._scheduled_tasks_key(queue_name)

        await self._ensure_consumer_group(pending_tasks_key)

        count = 0
        async for key in self.client.scan_iter(match=f"{tasks_metadata_key}:*", count=10000):
            await self.client.delete(key)
            count += 1

        await self.client.xtrim(pending_tasks_key, maxlen=0)
        await self.client.delete(self._pending_index_key(queue_name))
        await self.client.delete(scheduled_key)
        await self.client.hdel(self._queues_registry_key(), queue_name)
        await self.client.delete(self._rate_limit_key(queue_name))
        sw_keys = [key async for key in self.client.scan_iter(match=self._sliding_window_key(queue_name, '*'), count=10000)]
        if sw_keys:
            await self.client.delete(*sw_keys)
        slot_keys = [key async for key in self.client.scan_iter(match=self._rate_limit_slot_key(queue_name, '*'), count=10000)]
        if slot_keys:
            await self.client.delete(*slot_keys)

        cron_key = self._cron_tasks_key(queue_name)
        count += await self.client.hlen(cron_key)
        await self.client.delete(cron_key)

        return count

    async def get_tasks(self, queue_name: str, task_ids: list[str]) -> dict[str,dict[str, Any]]:
        tasks_metadata_key = self._tasks_metadata_key(queue_name)

        if not task_ids:
            return {}

        task_json = await self.client.mget([f"{tasks_metadata_key}:{t}" for t in task_ids])
        tasks = [json.loads(d) for d in task_json if d]

        return {t['id']: t for t in tasks}

    async def schedule(self, queue_name: str, task_data: dict[str, Any], at: datetime, unique: bool = True) -> bool:
        task_data = apply_ttl_defaults_to_data(task_data, ttl=self.ttl, error_ttl=self.error_ttl)
        tasks_metadata_key = self._tasks_metadata_key(queue_name)
        scheduled_key = self._scheduled_tasks_key(queue_name)

        if unique:
            success = await self._create_tasks(queue_name, [task_data])
            if not success[0]:
                return False

        try:
            if not unique:
                await self.client.set(f"{tasks_metadata_key}:{task_data['id']}", json.dumps(task_data))

            score = at.timestamp()
            async with self.client.pipeline(transaction=False) as pipe:
                pipe.zadd(scheduled_key, {task_data['id']: score})
                pipe.hsetnx(self._queues_registry_key(), queue_name, "{}")
                await pipe.execute()

            return True
        except Exception as e:
            raise BackendError(f"Failed to schedule task: {e}") from e

    async def pop_scheduled(self, queue_name: str, now: datetime | None = None) -> list[dict[str, Any]]:
        scheduled_key = self._scheduled_tasks_key(queue_name)
        tasks_metadata_key = self._tasks_metadata_key(queue_name)

        score = now.timestamp() if now else time()

        task_id_entries = cast(list[bytes], await self.client.zrangebyscore(scheduled_key, 0, score))

        claimed_ids = []
        for entry in task_id_entries:
            removed = await self.client.zrem(scheduled_key, entry)

            if removed <= 0:
                # some other worker already got this task at the same time, skip
                continue

            task_id = entry.decode() if isinstance(entry, bytes) else entry
            claimed_ids.append(task_id)

        if not claimed_ids:
            return []

        task_jsons = await self.client.mget([f"{tasks_metadata_key}:{tid}" for tid in claimed_ids])
        return [json.loads(tj) for tj in task_jsons if tj]

    async def store_result(self, queue_name: str, task_data: dict[str, Any]) -> bool:
        tasks_metadata_key = self._tasks_metadata_key(queue_name)
        finished_tasks_key = self._finished_tasks_key(queue_name)
        pending_tasks_key = self._pending_tasks_key(queue_name)

        await self._ensure_consumer_group(finished_tasks_key)

        message_id = None
        if task_data["id"] in self._pending_messages:
            stored_queue, message_id = self._pending_messages[task_data["id"]]

            if queue_name != stored_queue:  # this should never happen
                raise BackendError("queue name mismatch")

        try:
            # trim older messages to keep the stream small
            min_id = f"{int((time() - self._results_stream_ttl) * 1000)}-0"

            async with self.client.pipeline(transaction=True) as pipe:
                # update task metadata with the results
                pipe.set(f"{tasks_metadata_key}:{task_data['id']}", json.dumps(task_data), ex=resolve_metadata_ttl(task_data, ttl=self.ttl, error_ttl=self.error_ttl))
                # add to finished stream for get_result notifications
                if task_data["finished_at"] is not None:  # only send notification on finished task (for retriable tasks we continue to wait)
                    pipe.xadd(finished_tasks_key, {"task_id": task_data["id"]}, minid=min_id)
                    pipe.incr(self._completed_counter_key(queue_name))
                # ack and delete the task from the stream (cleanup)
                if message_id:
                    pipe.xack(pending_tasks_key, self.consumer_group, message_id)
                    pipe.xdel(pending_tasks_key, message_id)

                await pipe.execute()

            self._pending_messages.pop(task_data["id"], None)
            return True
        except Exception as e:
            raise BackendError(f"Failed to store task result: {e}") from e

    async def cancel(self, queue_name: str, task_id: str) -> dict[str, Any] | None:
        tasks_metadata_key = self._tasks_metadata_key(queue_name)
        scheduled_key = self._scheduled_tasks_key(queue_name)
        pending_tasks_key = self._pending_tasks_key(queue_name)
        pending_index_key = self._pending_index_key(queue_name)

        await self._ensure_consumer_group(pending_tasks_key)

        raw = await self.client.get(f"{tasks_metadata_key}:{task_id}")
        if not raw:
            return None

        task_data: dict[str, Any] = json.loads(raw)

        if task_data.get("finished_at") is not None:
            return None

        if task_data.get("status") in ("scheduled", "retrying"):
            removed = await self.client.zrem(scheduled_key, task_id)
            if removed > 0:
                return await self._finalize_cancellation(queue_name, task_data)
            # else: scheduled task just got into pending queue

        raw_message_id = await self.client.hget(pending_index_key, task_id)
        if raw_message_id is None:
            # already claimed by a worker (or never queued) -> cancellation fails
            return None

        message_id = raw_message_id.decode() if isinstance(raw_message_id, bytes) else raw_message_id

        # XDEL is atomic, so only one of two concurrent cancellations wins
        removed = await self.client.xdel(pending_tasks_key, message_id)
        await self.client.hdel(pending_index_key, task_id)

        if removed <= 0:
            # stale index entry -> the message was already removed
            return None

        return await self._finalize_cancellation(queue_name, task_data)

    async def _finalize_cancellation(self, queue_name: str, task_data: dict[str, Any]) -> dict[str, Any]:
        task_data["status"] = "cancelled"
        task_data["finished_at"] = datetime.now(timezone.utc).isoformat()

        async with self.client.pipeline(transaction=True) as pipe:
            pipe.set(
                f"{self._tasks_metadata_key(queue_name)}:{task_data['id']}",
                json.dumps(task_data),
                ex=resolve_metadata_ttl(task_data, ttl=self.ttl, error_ttl=self.error_ttl),
            )
            # notify waiters (wait_for) that the task reached a terminal state
            min_id = f"{int((time() - self._results_stream_ttl) * 1000)}-0"
            pipe.xadd(self._finished_tasks_key(queue_name), {"task_id": task_data["id"]}, minid=min_id)
            await pipe.execute()

        return task_data

    async def delete_task(self, queue_name: str, task_id: str) -> bool:
        tasks_metadata_key = self._tasks_metadata_key(queue_name)
        return bool(await self.client.delete(f"{tasks_metadata_key}:{task_id}"))

    async def get_stats(self, queue_name: str) -> dict[str, int]:
        scheduled_tasks_key = self._scheduled_tasks_key(queue_name)
        pending_tasks_key = self._pending_tasks_key(queue_name)

        pending = await self.client.xlen(pending_tasks_key)
        completed = await self.client.get(self._completed_counter_key(queue_name))

        return {
            "pending": pending,
            "completed": int(completed) if completed else 0,
            "scheduled": await self.client.zcard(scheduled_tasks_key),
        }

    async def get_all_tasks(self, queue_name: str) -> list[dict[str, Any]]:
        tasks_metadata_key = self._tasks_metadata_key(queue_name)

        keys = []
        async for key in self.client.scan_iter(match=f"{tasks_metadata_key}:*", count=10000):
            keys.append(key)

        if not keys:
            return []

        all_tasks_data = await self.client.mget(keys)
        return [json.loads(task_json) for task_json in all_tasks_data if task_json]

    async def get_results(self, queue_name: str, task_ids: list[str], timeout: float | None = None) -> dict[str,dict[str, Any]]:
        tasks_metadata_key = self._tasks_metadata_key(queue_name)
        finished_tasks_key = self._finished_tasks_key(queue_name)

        if not task_ids:
            return {}

        results = {}
        remaining_ids = task_ids[:]

        last_id: str | bytes = "0-0"
        if timeout is not None and timeout >= 0:
            with contextlib.suppress(redis.ResponseError):
                last_id = (await self.client.xinfo_stream(finished_tasks_key))["last-generated-id"]

        tasks = await self.client.mget([f"{tasks_metadata_key}:{t}" for t in task_ids])
        for task_json in tasks:
            if not task_json:
                continue
            t = json.loads(task_json)

            if t.get("finished_at"):
                 results[t["id"]] = t
                 remaining_ids.remove(t["id"])

        if not remaining_ids:
            return results

        if timeout is None or timeout < 0:
            return results

        # endless wait if timeout == 0
        deadline = None if timeout == 0 else asyncio.get_running_loop().time() + timeout

        while True:
            if deadline:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    raise TimeoutError(f"Did not complete within {timeout} seconds")
            else:
                remaining = 0

            messages = cast(_XReadResult, await self.client.xread(
                {finished_tasks_key: last_id},
                block=0 if deadline is None else max(1, int(remaining * 1000)),
                count=1000
            ))

            if not messages:
                continue

            for _, stream_messages in messages:
                for msg_id, data in stream_messages:
                    last_id = msg_id
                    raw_task_id = data.get(b"task_id")
                    if raw_task_id is None:
                        continue
                    task_id = raw_task_id.decode()

                    if task_id in remaining_ids:
                        task_json = await self.client.get(f"{tasks_metadata_key}:{task_id}")
                        if not task_json:
                            continue
                        t = json.loads(task_json)

                        if t.get("finished_at"):  # should be always true because we only get notifications for finished tasks
                            results[t["id"]] = t
                            remaining_ids.remove(t["id"])

                        if not remaining_ids:
                            return results

    async def acknowledge(self, queue_name: str, task_ids: list[str]) -> None:
        pending_tasks_key = self._pending_tasks_key(queue_name)

        async with self.client.pipeline(transaction=False) as pipe:
            for task_id in task_ids:
                entry = self._pending_messages.pop(task_id, None)
                if entry is None:
                    continue
                _, message_id = entry
                pipe.xack(pending_tasks_key, self.consumer_group, message_id)
                pipe.xdel(pending_tasks_key, message_id)
            await pipe.execute()

    async def acquire_rate_limit(self, queue_name: str, key: str, max_rate: int, rate_period: float, task_id: str, strategy: str = "sliding_window") -> float | None:
        if strategy == "fixed_window":
            return await self._acquire_fixed_window(queue_name, key, max_rate, rate_period)

        return await self._acquire_sliding_window(queue_name, key, max_rate, rate_period, task_id)

    async def _assign_rate_limit_slot(self, queue_name: str, key: str, max_rate: int, rate_period: float, base_wait: float) -> float:
        slot_key = self._rate_limit_slot_key(queue_name, key)
        interval = rate_period / max_rate
        now = time()

        raw = await self.client.get(slot_key)
        last_slot = float(raw) if raw else 0.0

        next_slot = max(now + base_wait, last_slot + interval)
        wait = next_slot - now

        ttl = int(wait) + int(rate_period) + 2
        await self.client.set(slot_key, str(next_slot), ex=ttl)

        return max(wait, 0.01)

    async def _acquire_fixed_window(self, queue_name: str, key: str, max_rate: int, rate_period: float) -> float | None:
        rl_key = self._rate_limit_key(queue_name)
        ttl_ms = int(rate_period * 1000)

        async with self.client.pipeline(transaction=False) as pipe:
            pipe.hincrby(rl_key, key, 1)
            pipe.hpexpire(rl_key, ttl_ms, key, nx=True)
            pipe.hpttl(rl_key, key)
            results = await pipe.execute()

        count = results[0]

        if count <= max_rate:
            return None

        # over limit - undo increment
        await self.client.hincrby(rl_key, key, -1)
        pttl_result = results[2]
        remaining_ms = pttl_result[0] if pttl_result and pttl_result[0] > 0 else ttl_ms
        base_wait = remaining_ms / 1000.0

        return await self._assign_rate_limit_slot(queue_name, key, max_rate, rate_period, base_wait)

    async def _acquire_sliding_window(self, queue_name: str, key: str, max_rate: int, rate_period: float, task_id: str) -> float | None:
        rl_key = self._sliding_window_key(queue_name, key)
        now = time()
        window_start = now - rate_period

        async with self.client.pipeline(transaction=False) as pipe:
            pipe.zremrangebyscore(rl_key, 0, window_start)
            pipe.zcard(rl_key)
            pipe.zadd(rl_key, {task_id: now})
            pipe.expire(rl_key, int(rate_period) + 1)
            results = await pipe.execute()

        current_count = results[1]

        if current_count < max_rate:
            return None

        # over limit - remove the entry we just added
        await self.client.zrem(rl_key, task_id)

        # calculate base wait time from oldest entry in the window
        oldest = await self.client.zrange(rl_key, 0, 0, withscores=True)
        if oldest:
            base_wait = max(float(oldest[0][1]) + rate_period - now, 0.01)
        else:
            base_wait = rate_period

        return await self._assign_rate_limit_slot(queue_name, key, max_rate, rate_period, base_wait)

    async def _decode_messages(self, queue_name: str, messages: _StreamMessages) -> list[dict[str, Any]]:
        """Decode stream entries into task data and remember their message ids for acknowledge().

        Entries that cannot be decoded are acknowledged and deleted, so one bad entry can not
        block the rest of its batch or stale task recovery for the whole queue.
        """
        tasks: list[dict[str, Any]] = []
        invalid_ids: list[bytes] = []

        for message_id, fields in messages:
            try:
                task_data = json.loads(fields[b"data"])
                task_id = task_data["id"]

                # store message_id for acknowledge()
                self._pending_messages[task_id] = (queue_name, message_id.decode())
            except (KeyError, TypeError, ValueError) as e:
                logger.error("Discarding undecodable stream entry", extra={"log_context": {"queue": queue_name, "message_id": message_id.decode(), "error": f"{type(e).__name__}: {e}"}})
                invalid_ids.append(message_id)
                continue

            tasks.append(task_data)

        if invalid_ids:
            pending_tasks_key = self._pending_tasks_key(queue_name)
            async with self.client.pipeline(transaction=True) as pipe:
                pipe.xack(pending_tasks_key, self.consumer_group, *invalid_ids)
                pipe.xdel(pending_tasks_key, *invalid_ids)
                await pipe.execute()

        return tasks

    async def _ensure_consumer_group(self, stream_key: str) -> None:
        if stream_key in self._initialized_groups:
            return

        try:
            # id="0" = start from beginning to include existing messages
            await self.client.xgroup_create(stream_key, self.consumer_group, id="0", mkstream=True)
        except redis.ResponseError:
            # group already exists, ignore
            pass
        else:
            # only set as initiated when we actually finished xgroup_create call
            self._initialized_groups.add(stream_key)

    async def list_queues(self) -> dict[str, int]:
        queue_names = await self.client.hkeys(self._queues_registry_key())

        queues = {}
        for raw_name in sorted(queue_names):
            queue_name = raw_name.decode() if isinstance(raw_name, bytes) else raw_name
            try:
                pending_count = await self.client.xlen(self._pending_tasks_key(queue_name))
                queues[queue_name] = int(pending_count)
            except redis.ResponseError:
                queues[queue_name] = 0

        return queues

    async def get_scheduled(self, queue_name: str) -> list[dict[str, Any]]:
        scheduled_key = self._scheduled_tasks_key(queue_name)
        tasks_metadata_key = self._tasks_metadata_key(queue_name)

        task_ids = await self.client.zrange(scheduled_key, 0, -1)

        if not task_ids:
            return []

        keys = [
            f"{tasks_metadata_key}:{(tid.decode() if isinstance(tid, bytes) else tid)}"
            for tid in task_ids
        ]
        task_jsons = await self.client.mget(keys)
        return [json.loads(tj) for tj in task_jsons if tj]

    async def add_cron(self, queue_name: str, deterministic_id: str, task_cron: dict[str, Any]) -> bool:
        cron_key = self._cron_tasks_key(queue_name)
        return bool(await self.client.hsetnx(cron_key, deterministic_id, json.dumps(task_cron)))

    async def delete_cron(self, queue_name: str, deterministic_id: str) -> bool:
        cron_key = self._cron_tasks_key(queue_name)
        return bool(await self.client.hdel(cron_key, deterministic_id))

    async def get_crons(self, queue_name: str) -> list[dict[str, Any]]:
        cron_key = self._cron_tasks_key(queue_name)
        cron_data = await self.client.hvals(cron_key)
        return [json.loads(d) for d in cron_data]

    async def store_workflow(self, queue_name: str, workflow_data: dict[str, Any]) -> bool:
        workflows_key = self._workflows_key(queue_name)
        workflow_id = workflow_data['id']
        pending_index_key = self._workflow_pending_index_key(queue_name)
        finished_workflows_key = self._finished_workflows_key(queue_name)

        try:
            async with self.client.pipeline(transaction=True) as pipe:
                pipe.hset(workflows_key, workflow_id, json.dumps(workflow_data))
                if self.ttl:
                    pipe.hexpire(workflows_key, self.ttl, workflow_id)

                if workflow_data.get('completed') or workflow_data.get('exception'):
                    pipe.srem(pending_index_key, workflow_id)
                    # notify waiters (trim older messages to keep the stream small)
                    min_id = f"{int((time() - self._results_stream_ttl) * 1000)}-0"
                    pipe.xadd(finished_workflows_key, {"workflow_id": workflow_id}, minid=min_id)
                else:
                    pipe.sadd(pending_index_key, workflow_id)

                await pipe.execute()
            return True
        except Exception as e:
            raise BackendError(f"Failed to store workflow: {e}") from e

    async def get_workflows(self, queue_name: str, workflow_ids: list[str]) -> dict[str, dict[str, Any]]:
        workflows_key = self._workflows_key(queue_name)

        if not workflow_ids:
            return {}

        try:
            data = await self.client.hmget(workflows_key, workflow_ids)
            result = {}
            for wf_json in data:
                if wf_json:
                    wf = json.loads(wf_json)
                    result[wf["id"]] = wf
            return result
        except Exception as e:
            raise BackendError(f"Failed to get workflows: {e}") from e

    async def get_all_workflows(self, queue_name: str) -> list[dict[str, Any]]:
        workflows_key = self._workflows_key(queue_name)

        try:
            all_data = await self.client.hvals(workflows_key)
            return [json.loads(wf_json) for wf_json in all_data if wf_json]
        except Exception as e:
            raise BackendError(f"Failed to get all workflows: {e}") from e

    async def get_workflow_results(self, queue_name: str, workflow_ids: list[str], timeout: float | None = None) -> dict[str, dict[str, Any]]:
        workflows_key = self._workflows_key(queue_name)
        finished_workflows_key = self._finished_workflows_key(queue_name)

        if not workflow_ids:
            return {}

        results = {}
        remaining_ids = workflow_ids[:]

        last_id: str | bytes = "0-0"
        if timeout is not None and timeout >= 0:
            with contextlib.suppress(redis.ResponseError):
                last_id = (await self.client.xinfo_stream(finished_workflows_key))["last-generated-id"]

        workflow_jsons = await self.client.hmget(workflows_key, workflow_ids)
        for wf_json in workflow_jsons:
            if not wf_json:
                continue
            wf = json.loads(wf_json)

            if wf.get("completed") or wf.get("exception"):
                results[wf["id"]] = wf
                remaining_ids.remove(wf["id"])

        if not remaining_ids:
            return results

        if timeout is None or timeout < 0:
            return results

        # endless wait if timeout == 0
        deadline = None if timeout == 0 else asyncio.get_running_loop().time() + timeout

        while True:
            if deadline:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    raise TimeoutError(f"Did not complete within {timeout} seconds")
            else:
                remaining = 0

            messages = cast(_XReadResult, await self.client.xread(
                {finished_workflows_key: last_id},
                block=0 if deadline is None else max(1, int(remaining * 1000)),
                count=1000)
            )

            if not messages:
                continue

            for _, stream_messages in messages:
                for msg_id, data in stream_messages:
                    last_id = msg_id
                    raw_workflow_id = data.get(b"workflow_id")
                    if raw_workflow_id is None:
                        continue

                    workflow_id = raw_workflow_id.decode()

                    if workflow_id in remaining_ids:
                        wf_json = await self.client.hget(workflows_key, workflow_id)
                        if not wf_json:
                            continue
                        wf = json.loads(wf_json)

                        if wf.get("completed") or wf.get("exception"):  # should be always true because we only get notifications for finished workflows
                            results[wf["id"]] = wf
                            remaining_ids.remove(workflow_id)

                        if not remaining_ids:
                            return results

    async def get_pending_workflows(self, queue_name: str) -> list[dict[str, Any]]:
        workflows_key = self._workflows_key(queue_name)
        pending_index_key = self._workflow_pending_index_key(queue_name)

        try:
            workflow_ids = await self.client.smembers(pending_index_key)
            if not workflow_ids:
                return []

            ids = [wid.decode() if isinstance(wid, bytes) else wid for wid in workflow_ids]
            data = await self.client.hmget(workflows_key, ids)
            return [json.loads(wf_json) for wf_json in data if wf_json]
        except Exception as e:
            raise BackendError(f"Failed to get pending workflows: {e}") from e

    async def delete_workflow(self, queue_name: str, workflow_id: str) -> bool:
        workflows_key = self._workflows_key(queue_name)
        pending_index_key = self._workflow_pending_index_key(queue_name)
        try:
            async with self.client.pipeline(transaction=True) as pipe:
                pipe.hdel(workflows_key, workflow_id)
                pipe.srem(pending_index_key, workflow_id)
                results = await pipe.execute()
            return int(results[0]) > 0
        except Exception as e:
            raise BackendError(f"Failed to delete workflow: {e}") from e

    async def get_stale_messages(self, queue_name: str, min_idle_ms: int) -> list[dict[str, Any]]:
        pending_tasks_key = self._pending_tasks_key(queue_name)
        await self._ensure_consumer_group(pending_tasks_key)

        try:
            stale_messages = await self.client.xautoclaim(
                pending_tasks_key,
                self.consumer_group,
                self.consumer_name,
                min_idle_time=min_idle_ms,  # in ms
                count=1000,
            )
        except Exception as e:
            raise BackendError(f"Failed to get stale tasks: {e}") from e

        if not stale_messages or not stale_messages[1]:
            # no stale tasks
            return []

        return await self._decode_messages(queue_name, cast(_StreamMessages, stale_messages[1]))

    async def heartbeat(self, queue_name: str, task_ids: list[str]) -> None:
        pending_tasks_key = self._pending_tasks_key(queue_name)

        message_ids = []
        for task_id in task_ids:
            entry = self._pending_messages.get(task_id) # task_id -> (queue_name, message_id)
            if entry is None:
                continue
            stored_queue, message_id = entry
            if stored_queue == queue_name:
                message_ids.append(message_id)

        if not message_ids:
            return

        try:
            await self.client.xclaim(
                pending_tasks_key,
                self.consumer_group,
                self.consumer_name,
                0,
                message_ids,  # type: ignore[arg-type]
                justid=True,
            )
        except Exception as e:
            raise BackendError(f"Failed to heartbeat tasks: {e}") from e
