import argparse
import logging
import os
import signal
import socket
import threading
import time
from typing import cast
from uuid import UUID

from psycopg2 import DataError, IntegrityError
from psycopg2 import Error as DatabaseError
from redis import Redis
from redis.exceptions import RedisError

from pulsecommerce.config import (
    CLAIM_IDLE_MS,
    CONSUMER_GROUP,
    DLQ_STREAM_NAME,
    MAX_DELIVERIES,
    STREAM_NAME,
    WORKER_HEARTBEAT_INTERVAL_SECONDS,
    WORKER_HEARTBEAT_PREFIX,
    WORKER_HEARTBEAT_TTL_SECONDS,
    WORKER_STOP_PREFIX,
)
from pulsecommerce.csv_adapter import normalize_kaggle_csv
from pulsecommerce.step_06_database import (
    mark_batch_error,
    mark_batch_processing,
    persist_batch,
)
from pulsecommerce.normalize import normalize_dummyjson
from pulsecommerce.woocommerce import normalize_woocommerce
from pulsecommerce.olist_adapter import normalize_olist
from pulsecommerce.step_03_staging import read_staged_payload
from pulsecommerce.step_04_streams import ensure_consumer_group, redis_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger("pulsecommerce.step_05_worker")

_REFRESH_LEASE = """
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then
    return 0
end
redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[3], 0, ARGV[2], 'JUSTID')
return 1
"""


def _renew_lease(client: Redis, worker_id: str, entry_id: str, stop: threading.Event) -> None:
    while not stop.wait(CLAIM_IDLE_MS / 3000):
        try:
            if not client.eval(_REFRESH_LEASE, 1, STREAM_NAME, CONSUMER_GROUP, entry_id, worker_id):
                return
        except RedisError:
            LOGGER.exception("Could not renew processing lease for %s", entry_id)



def process_entry(
    client: Redis,
    worker_id: str,
    entry_id: str,
    fields: dict[str, str],
) -> None:
    started_at = time.perf_counter()
    batch_id = fields["batch_id"]
    record = mark_batch_processing(batch_id, worker_id)
    if record is None:
        acknowledge(client, entry_id)
        return
    # Redis delivers a reference. PostgreSQL owns the metadata for that batch.
    source, staged_path, checksum = record
    raw_payload = read_staged_payload(staged_path, checksum)
    if source in ("dummyjson", "synthetic"):
        orders = normalize_dummyjson(raw_payload, source=source)
    elif source == "kaggle_csv":
        orders = normalize_kaggle_csv(raw_payload)
    elif source == "olist":
        orders = normalize_olist(raw_payload)
    elif source == "woocommerce":
        orders = normalize_woocommerce(raw_payload)
    else:
        raise ValueError("Unsupported source: " + source)
    processing_time_ms = persist_batch(
        batch_id,
        checksum,
        worker_id,
        orders,
        started_at,
    )
    acknowledge(client, entry_id)
    if processing_time_ms is None:
        return
    LOGGER.info(
        "Committed batch %s with %s input orders in %.2f ms",
        batch_id,
        len(orders),
        processing_time_ms,
    )


def acknowledge(client: Redis, entry_id: str) -> None:
    try:
        client.xack(STREAM_NAME, CONSUMER_GROUP, entry_id)
    except RedisError:
        LOGGER.exception("Could not acknowledge %s; Redis can redeliver it", entry_id)


def _delivery_count(client: Redis, entry_id: str) -> int:
    pending = client.xpending_range(
        STREAM_NAME, CONSUMER_GROUP, entry_id, entry_id, 1
    )
    if not pending:
        return 0
    return int(pending[0]["times_delivered"])


_MOVE_TO_DLQ = """
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then
    return 0
end
local dlq_id = redis.call('HGET', KEYS[3], ARGV[4])
if not dlq_id or #redis.call('XRANGE', KEYS[2], dlq_id, dlq_id) == 0 then
    dlq_id = redis.call('XADD', KEYS[2], '*', unpack(ARGV, 5))
    redis.call('HSET', KEYS[3], ARGV[4], dlq_id)
end
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
return dlq_id
"""


def _send_to_dlq(
    client: Redis,
    entry_id: str,
    fields: dict[str, str],
    worker_id: str,
    error: Exception,
) -> None:
    batch_id = fields.get("batch_id", "unknown")
    registered_id = _valid_batch_id(fields)
    if registered_id and not mark_batch_error(registered_id, "failed", str(error)):
        acknowledge(client, entry_id)
        return
    details = {
            "original_stream_id": entry_id,
            "batch_id": batch_id,
            "source": fields.get("source", "unknown"),
            "attempts": str(_delivery_count(client, entry_id)),
            "error_class": type(error).__name__,
            "error_message": str(error)[:1000],
            "worker_id": worker_id,
            "failed_at": str(time.time()),
    }
    details_args = [value for pair in details.items() for value in pair]
    if client.eval(
        _MOVE_TO_DLQ, 3, STREAM_NAME, DLQ_STREAM_NAME, DLQ_STREAM_NAME + ":by_batch",
        CONSUMER_GROUP, entry_id, worker_id, registered_id or entry_id, *details_args,
    ):
        if registered_id:
            mark_batch_error(registered_id, "dead_letter", str(error))
        LOGGER.error("Batch %s moved to DLQ after repeated failure: %s", batch_id, error)


def _valid_batch_id(fields: dict[str, str]) -> str | None:
    try:
        return str(UUID(fields.get("batch_id", "")))
    except ValueError:
        return None


def _handle_entry(
    client: Redis,
    worker_id: str,
    entry_id: str,
    fields: dict[str, str],
) -> None:
    stop = threading.Event()
    lease = threading.Thread(
        target=_renew_lease, args=(client, worker_id, entry_id, stop), daemon=True
    )
    lease.start()
    try:
        _process_with_retries(client, worker_id, entry_id, fields)
    finally:
        stop.set()
        lease.join()


def _process_with_retries(
    client: Redis, worker_id: str, entry_id: str, fields: dict[str, str]
) -> None:
    try:
        process_entry(client, worker_id, entry_id, fields)
    except Exception as error:
        if isinstance(error, (DatabaseError, RedisError)) and not isinstance(error, (DataError, IntegrityError)):
            LOGGER.exception("Infrastructure failure for %s; entry remains retryable", entry_id)
            return
        LOGGER.exception("Processing failed for stream entry %s", entry_id)
        batch_id = _valid_batch_id(fields)
        try:
            delivery_count = _delivery_count(client, entry_id)
            if delivery_count >= MAX_DELIVERIES:
                _send_to_dlq(client, entry_id, fields, worker_id, error)
            elif batch_id:
                mark_batch_error(batch_id, "failed", str(error))
        except (DatabaseError, RedisError):
            LOGGER.exception("Could not record failure for %s; entry remains pending", entry_id)


def _reclaim_pending(client: Redis, worker_id: str, cursor: str) -> str:
    response = client.xautoclaim(
        STREAM_NAME,
        CONSUMER_GROUP,
        worker_id,
        min_idle_time=CLAIM_IDLE_MS,
        start_id=cursor,
        count=1,
    )
    next_cursor, entries = response[:2]
    for entry_id, fields in entries:
        _handle_entry(client, worker_id, entry_id, fields)
    return next_cursor


def _write_worker_heartbeat(
    client: Redis,
    worker_id: str,
    stop_event: threading.Event,
) -> None:
    heartbeat_key = WORKER_HEARTBEAT_PREFIX + worker_id
    while not stop_event.is_set():
        try:
            client.set(heartbeat_key, str(time.time()), ex=WORKER_HEARTBEAT_TTL_SECONDS)
        except RedisError:
            LOGGER.exception("Could not refresh heartbeat for %s", worker_id)
        stop_event.wait(WORKER_HEARTBEAT_INTERVAL_SECONDS)


def run_worker(
    worker_id: str, shutdown: threading.Event | None = None, *, exit_after_claim: bool = False
) -> None:
    client = redis_client()
    ensure_consumer_group(client)
    LOGGER.info("Worker %s consuming %s", worker_id, STREAM_NAME)

    heartbeat_key = WORKER_HEARTBEAT_PREFIX + worker_id
    stop_key = WORKER_STOP_PREFIX + worker_id
    stop_heartbeat = threading.Event()
    heartbeat_thread = threading.Thread(
        target=_write_worker_heartbeat,
        args=(client, worker_id, stop_heartbeat),
        name="worker-heartbeat-" + worker_id,
        daemon=True,
    )
    heartbeat_thread.start()

    try:
        last_claim = 0.0
        claim_cursor = "0-0"
        while shutdown is None or not shutdown.is_set():
            if client.get(stop_key):
                LOGGER.info("Worker %s received a stop request", worker_id)
                break

            now = time.monotonic()
            if claim_cursor != "0-0" or now - last_claim >= max(CLAIM_IDLE_MS / 1000, 1):
                claim_cursor = _reclaim_pending(client, worker_id, claim_cursor)
                last_claim = now

            messages = client.xreadgroup(
                CONSUMER_GROUP,
                worker_id,
                {STREAM_NAME: ">"},
                count=1,
                block=2000,
            )
            for _, entries in messages:
                # This client decodes stream IDs and fields as strings.
                for entry_id, fields in cast(list[tuple[str, dict[str, str]]], entries):
                    if exit_after_claim:
                        LOGGER.warning("Demo crash after claiming %s", entry_id)
                        os._exit(86)
                    _handle_entry(client, worker_id, entry_id, fields)
    finally:
        stop_heartbeat.set()
        heartbeat_thread.join(timeout=WORKER_HEARTBEAT_INTERVAL_SECONDS + 1)
        client.delete(heartbeat_key, stop_key)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run one Redis Streams order worker.")
    parser.add_argument(
        "--worker-id",
        default=socket.gethostname() + "-" + str(int(time.time())),
    )
    parser.add_argument("--exit-after-claim", action="store_true", help="Crash this demo worker after claiming a new entry")
    args = parser.parse_args()
    shutdown = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: shutdown.set())
    signal.signal(signal.SIGINT, lambda *_: shutdown.set())
    run_worker(args.worker_id, shutdown, exit_after_claim=args.exit_after_claim)
