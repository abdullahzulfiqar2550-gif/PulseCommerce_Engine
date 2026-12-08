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


def enqueue_batch(
    client: redis.Redis,
    batch_id: str,
    source: str,
    staged_path: str,
    checksum: str,
    row_count_hint: int | None,
) -> str:
    return client.xadd(
        STREAM_NAME,
        {
            "batch_id": batch_id,
            "source": source,
            "staged_path": staged_path,
            "checksum": checksum,
            "row_count_hint": str(row_count_hint or 0),
        },
    )
