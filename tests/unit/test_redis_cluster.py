from redis.crc import key_slot

from sheppy import RedisBackend


def test_cluster_queue_keys_share_a_hash_slot():
    backend = RedisBackend(cluster=True)
    keys = [
        f"{backend._tasks_metadata_key('queue')}:task-id",
        backend._scheduled_tasks_key("queue"),
        backend._cron_tasks_key("queue"),
        backend._workflows_key("queue"),
        backend._workflow_pending_index_key("queue"),
        backend._finished_workflows_key("queue"),
        backend._pending_tasks_key("queue"),
        backend._pending_index_key("queue"),
        backend._finished_tasks_key("queue"),
        backend._completed_counter_key("queue"),
        backend._worker_metadata_key("queue"),
        backend._rate_limit_key("queue"),
        backend._sliding_window_key("queue", "key"),
        backend._rate_limit_slot_key("queue", "key"),
    ]

    assert backend._tasks_metadata_key("queue") == "sheppy:tasks:{queue}"
    assert len({key_slot(key.encode()) for key in keys}) == 1


def test_standalone_queue_keys_are_unchanged():
    backend = RedisBackend()

    assert backend._tasks_metadata_key("queue") == "sheppy:tasks:queue"
    assert backend._scheduled_tasks_key("queue") == "sheppy:scheduled:queue"
    assert backend._workflows_key("queue") == "sheppy:workflows:metadata:queue"
    assert backend._rate_limit_key("queue") == "sheppy:ratelimit:queue"
