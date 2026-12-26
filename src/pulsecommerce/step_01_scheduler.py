"""Run scheduled API ingestion, CSV inbox scanning and batch reconciliation."""

import argparse
import logging
from random import uniform
import time

from pulsecommerce.config import PROJECT_ROOT, WC_STORE_URL
from pulsecommerce.step_02_ingest import ingest_csv, ingest_dummyjson, ingest_woocommerce
from pulsecommerce.step_07_reconcile import reconcile_pending_batches
from pulsecommerce.woocommerce import WooCommerceHTTPError

LOGGER = logging.getLogger(__name__)


def scan_inbox() -> None:
    for path in sorted((PROJECT_ROOT / "data" / "inbox").glob("*.csv")):
        try:
            ingest_csv(path, skip_seen=True)
        except Exception:
            LOGGER.exception("Could not ingest inbox file %s", path.name)


class WooCommercePoll:
    """Back off the store independently of CSV intake and queue recovery."""

    def __init__(self, interval: int):
        self.interval = interval
        self.delay = interval
        self.next_poll = 0.0

    def run_if_due(self) -> None:
        if time.monotonic() < self.next_poll:
            return

        retry_after = 0.0
        try:
            batch_ids = ingest_woocommerce()
        except WooCommerceHTTPError as error:
            retry_after = error.retry_after_seconds
            if error.status in (401, 403):
                retry_after = max(retry_after, 900)
            LOGGER.warning("%s", error)
            batch_ids = []
        except Exception:
            LOGGER.exception("WooCommerce poll failed")
            batch_ids = []

        if batch_ids:
            self.delay = self.interval
            wait = self.delay
        else:
            self.delay = min(self.delay * 2, max(self.interval, 600))
            wait = max(retry_after, self.delay + uniform(0, self.delay * 0.2))
            LOGGER.info("Next WooCommerce poll is eligible in %.0f seconds", wait)
        self.next_poll = time.monotonic() + wait


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--dummyjson", action="store_true")
    args = parser.parse_args()
    if args.interval < 1:
        parser.error("--interval must be positive")
    jobs = [scan_inbox, reconcile_pending_batches]
    store_poll = WooCommercePoll(args.interval) if WC_STORE_URL else None
    if args.dummyjson:
        jobs.append(ingest_dummyjson)
    while True:
        for job in jobs:
            try:
                job()
            except Exception:
                LOGGER.exception("Scheduled job %s failed; will retry", job.__name__)
        if store_poll is not None:
            store_poll.run_if_due()
        time.sleep(args.interval)
