import redis
from redis.exceptions import ResponseError

from pulsecommerce.config import (
    CONSUMER_GROUP,
    REDIS_HOST,
    REDIS_PORT,
    STREAM_NAME,
)


def redis_client() -> redis.Redis:
    client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
    )
    client.ping()
    return client


def ensure_consumer_group(client: redis.Redis) -> None:
    try:
        client.xgroup_create(STREAM_NAME, CONSUMER_GROUP, id="0", mkstream=True)
    except ResponseError as error:
        if "BUSYGROUP" not in str(error):
            raise


def queue_counts(client: redis.Redis) -> tuple[int | None, int]:
    """Return waiting and in-flight entries from the same Redis snapshot."""
    if client.exists(STREAM_NAME):
        for group in client.xinfo_groups(STREAM_NAME):
            if group["name"] == CONSUMER_GROUP:
                return group.get("lag"), int(group["pending"])
    return client.xlen(STREAM_NAME), 0


def enqueue_batch(
    client: redis.Redis,
    batch_id: str,
    source: str,
    staged_path: str,
    checksum: str,
    row_count_hint: int | None,
) -> str:
    entry_id = client.xadd(
        STREAM_NAME,
        {
            "batch_id": batch_id,
            "source": source,
            "staged_path": staged_path,
            "checksum": checksum,
            "row_count_hint": str(row_count_hint or 0),
        },
    )
    return entry_id.decode() if isinstance(entry_id, bytes) else entry_id
