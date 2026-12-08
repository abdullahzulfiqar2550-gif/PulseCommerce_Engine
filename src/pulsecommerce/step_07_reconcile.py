import logging

from pulsecommerce.config import CLAIM_IDLE_MS, CONSUMER_GROUP, DLQ_STREAM_NAME, STREAM_NAME
from pulsecommerce.step_06_database import mark_batch_error, mark_batch_queued, recoverable_batches
from pulsecommerce.step_04_streams import enqueue_batch, ensure_consumer_group, redis_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger("pulsecommerce.step_07_reconcile")


def _stream_id(value: str) -> tuple[int, int]:
    timestamp, sequence = value.split("-", 1)
    return int(timestamp), int(sequence)


def _active_entry(client, entry_id: str, batch_id: str) -> bool:
    entries = client.xrange(STREAM_NAME, min=entry_id, max=entry_id, count=1)
    if not entries or entries[0][1].get("batch_id") != batch_id:
        return False
    group = next(
        group for group in client.xinfo_groups(STREAM_NAME)
        if group["name"] == CONSUMER_GROUP
    )
    if _stream_id(entry_id) > _stream_id(group["last-delivered-id"]):
        return True
    return bool(client.xpending_range(STREAM_NAME, CONSUMER_GROUP, entry_id, entry_id, 1))


def reconcile_pending_batches() -> int:
    recovered = 0
    with redis_client() as client, client.lock("pulse:reconcile", timeout=300, blocking_timeout=1):
        ensure_consumer_group(client)
        for batch_id, source, staged_path, checksum, rows, old_id in recoverable_batches(CLAIM_IDLE_MS):
            if old_id and _active_entry(client, old_id, batch_id):
                continue
            dlq_id = client.hget(DLQ_STREAM_NAME + ":by_batch", batch_id)
            dead_entries = client.xrange(DLQ_STREAM_NAME, dlq_id, dlq_id, count=1) if dlq_id else []
            if dead_entries:
                mark_batch_error(batch_id, "dead_letter", dead_entries[0][1]["error_message"])
                continue
            entry_id = enqueue_batch(client, batch_id, source, staged_path, checksum, rows)
            mark_batch_queued(batch_id, entry_id)
            recovered += 1
            LOGGER.info("Re-enqueued batch %s as %s", batch_id, entry_id)
    return recovered


if __name__ == "__main__":
    total = reconcile_pending_batches()
    LOGGER.info("Reconciliation complete: %s batch(es) re-enqueued", total)
