import argparse
import logging
import socket
import threading
import time

from redis import Redis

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
from pulsecommerce.database import (
    mark_batch_error,
    mark_batch_processing,
    persist_batch,
)
from pulsecommerce.normalize import normalize_dummyjson
from pulsecommerce.olist_adapter import normalize_olist
from pulsecommerce.staging import read_staged_payload
from pulsecommerce.streams import ensure_consumer_group, redis_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger("pulsecommerce.worker")


def process_entry(
    client: Redis,
    worker_id: str,
    entry_id: str,
    fields: dict[str, str],
) -> None:
    started_at = time.perf_counter()
    batch_id = fields["batch_id"]
    mark_batch_processing(batch_id, worker_id)
    raw_payload = read_staged_payload(fields["staged_path"], fields["checksum"])
    if fields["source"] == "dummyjson":
        orders = normalize_dummyjson(raw_payload)
    elif fields["source"] == "kaggle_csv":
        orders = normalize_kaggle_csv(raw_payload)
    elif fields["source"] == "olist":
        orders = normalize_olist(raw_payload)
    else:
        raise ValueError("Unsupported source: " + fields["source"])
    processing_time_ms = persist_batch(
        batch_id,
        fields["checksum"],
        worker_id,
        orders,
        started_at,
    )
    client.xack(STREAM_NAME, CONSUMER_GROUP, entry_id)
    LOGGER.info(
        "Committed batch %s with %s orders in %.2f ms",
        batch_id,
        len(orders),
        processing_time_ms,
    )


def _delivery_count(client: Redis, entry_id: str) -> int:
    pending = client.xpending_range(
        STREAM_NAME, CONSUMER_GROUP, entry_id, entry_id, 1
    )
    if not pending:
        return 0
    return int(pending[0]["times_delivered"])


def _send_to_dlq(
    client: Redis,
    entry_id: str,
    fields: dict[str, str],
    worker_id: str,
    error: Exception,
) -> None:
    batch_id = fields.get("batch_id", "unknown")
    if batch_id != "unknown":
        mark_batch_error(batch_id, "dead_letter", str(error))
    pipeline = client.pipeline(transaction=True)
    pipeline.xadd(
        DLQ_STREAM_NAME,
        {
            "original_stream_id": entry_id,
            "batch_id": batch_id,
            "source": fields.get("source", "unknown"),
            "attempts": str(_delivery_count(client, entry_id)),
            "error_class": type(error).__name__,
            "error_message": str(error)[:1000],
            "worker_id": worker_id,
            "failed_at": str(time.time()),
        },
    )
    pipeline.xack(STREAM_NAME, CONSUMER_GROUP, entry_id)
    pipeline.execute()
    LOGGER.error("Batch %s moved to DLQ after repeated failure: %s", batch_id, error)


def _handle_entry(
    client: Redis,
    worker_id: str,
    entry_id: str,
    fields: dict[str, str],
) -> None:
    try:
        process_entry(client, worker_id, entry_id, fields)
    except Exception as error:
        LOGGER.exception("Processing failed for stream entry %s", entry_id)
        batch_id = fields.get("batch_id")
        delivery_count = _delivery_count(client, entry_id)
        if delivery_count >= MAX_DELIVERIES:
            _send_to_dlq(client, entry_id, fields, worker_id, error)
        elif batch_id:
            mark_batch_error(batch_id, "failed", str(error))


def _reclaim_pending(client: Redis, worker_id: str) -> None:
    response = client.xautoclaim(
        STREAM_NAME,
        CONSUMER_GROUP,
        worker_id,
        min_idle_time=CLAIM_IDLE_MS,
        start_id="0-0",
        count=10,
    )
    if len(response) < 2:
        return
    for entry_id, fields in response[1]:
        _handle_entry(client, worker_id, entry_id, fields)


def _write_worker_heartbeat(
    client: Redis,
    worker_id: str,
    stop_event: threading.Event,
) -> None:
    heartbeat_key = WORKER_HEARTBEAT_PREFIX + worker_id
    while not stop_event.is_set():
        client.set(
            heartbeat_key,
            str(time.time()),
            ex=WORKER_HEARTBEAT_TTL_SECONDS,
        )
        stop_event.wait(WORKER_HEARTBEAT_INTERVAL_SECONDS)


def run_worker(worker_id: str) -> None:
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
        while True:
            if client.get(stop_key):
                LOGGER.info("Worker %s received a stop request", worker_id)
                break

            now = time.monotonic()
            if now - last_claim >= max(CLAIM_IDLE_MS / 1000, 1):
                _reclaim_pending(client, worker_id)
                last_claim = now

            messages = client.xreadgroup(
                CONSUMER_GROUP,
                worker_id,
                {STREAM_NAME: ">"},
                count=1,
                block=2000,
            )
            for _, entries in messages:
                for entry_id, fields in entries:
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
    args = parser.parse_args()
    run_worker(args.worker_id)
