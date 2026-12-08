import logging

from pulsecommerce.database import mark_batch_queued, pending_batches
from pulsecommerce.streams import enqueue_batch, ensure_consumer_group, redis_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger("pulsecommerce.reconcile")


def reconcile_pending_batches() -> int:
    client = redis_client()
    ensure_consumer_group(client)
    recovered = 0
    for batch_id, source, staged_path, checksum, row_count_hint in pending_batches():
        entry_id = enqueue_batch(
            client,
            batch_id,
            source,
            staged_path,
            checksum,
            row_count_hint,
        )
        mark_batch_queued(batch_id, entry_id)
        recovered += 1
        LOGGER.info("Re-enqueued pending batch %s as %s", batch_id, entry_id)
    return recovered


if __name__ == "__main__":
    total = reconcile_pending_batches()
    LOGGER.info("Reconciliation complete: %s batch(es) re-enqueued", total)
