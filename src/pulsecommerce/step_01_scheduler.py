"""Run scheduled API ingestion, CSV inbox scanning and batch reconciliation."""

import argparse
import logging
import time

from pulsecommerce.config import PROJECT_ROOT, WC_STORE_URL
from pulsecommerce.step_02_ingest import ingest_csv, ingest_dummyjson, ingest_woocommerce
from pulsecommerce.step_07_reconcile import reconcile_pending_batches

LOGGER = logging.getLogger(__name__)


def scan_inbox() -> None:
    for path in sorted((PROJECT_ROOT / "data" / "inbox").glob("*.csv")):
        try:
            ingest_csv(path, skip_seen=True)
        except Exception:
            LOGGER.exception("Could not ingest inbox file %s", path.name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--dummyjson", action="store_true")
    args = parser.parse_args()
    if args.interval < 1:
        parser.error("--interval must be positive")
    jobs = [scan_inbox, reconcile_pending_batches]
    if WC_STORE_URL:
        jobs.append(ingest_woocommerce)
    if args.dummyjson:
        jobs.append(ingest_dummyjson)
    while True:
        for job in jobs:
            try:
                job()
            except Exception:
                LOGGER.exception("Scheduled job %s failed; will retry", job.__name__)
        time.sleep(args.interval)
