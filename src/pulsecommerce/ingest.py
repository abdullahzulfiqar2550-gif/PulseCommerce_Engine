import argparse
import json
import logging
from pathlib import Path

import requests

from pulsecommerce.config import DUMMYJSON_URL, MAX_CSV_BYTES, PROJECT_ROOT
from pulsecommerce.database import mark_batch_queued, register_batch
from pulsecommerce.staging import stage_payload
from pulsecommerce.streams import enqueue_batch, ensure_consumer_group, redis_client
from pulsecommerce.csv_adapter import csv_row_count
from pulsecommerce.olist_adapter import build_olist_payload

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger("pulsecommerce.ingest")


def _stage_and_enqueue(
    source: str,
    source_ref: str,
    raw_payload: bytes,
    suffix: str,
    row_count_hint: int | None,
) -> str:
    batch_id, checksum = stage_payload(raw_payload, suffix=suffix)
    staged_path = batch_id + suffix
    register_batch(
        batch_id=batch_id,
        source=source,
        source_ref=source_ref,
        staged_path=staged_path,
        checksum=checksum,
        row_count_hint=row_count_hint,
    )

    client = redis_client()
    ensure_consumer_group(client)
    entry_id = enqueue_batch(
        client,
        batch_id,
        source,
        staged_path,
        checksum,
        row_count_hint,
    )
    mark_batch_queued(batch_id, entry_id)
    LOGGER.info(
        "Staged and queued %s batch %s (%s rows; stream entry %s)",
        source,
        batch_id,
        row_count_hint if row_count_hint is not None else "unknown",
        entry_id,
    )
    return batch_id


def ingest_dummyjson() -> str:
    response = requests.get(DUMMYJSON_URL, params={"limit": 30}, timeout=(3, 15))
    response.raise_for_status()
    raw_payload = response.content
    try:
        payload = json.loads(raw_payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        row_count_hint = None
    else:
        carts = payload.get("carts") if isinstance(payload, dict) else None
        row_count_hint = len(carts) if isinstance(carts, list) else None

    return _stage_and_enqueue(
        "dummyjson",
        DUMMYJSON_URL,
        raw_payload,
        ".json",
        row_count_hint,
    )


def ingest_csv(csv_path: Path) -> str:
    resolved_path = csv_path.expanduser().resolve()
    if resolved_path.suffix.lower() != ".csv":
        raise ValueError("The Kaggle input must be a .csv file")
    if not resolved_path.is_file():
        raise FileNotFoundError("CSV file not found: " + str(resolved_path))
    file_size = resolved_path.stat().st_size
    if file_size > MAX_CSV_BYTES:
        raise ValueError(
            "CSV exceeds the configured size limit of "
            + str(MAX_CSV_BYTES)
            + " bytes"
        )
    raw_payload = resolved_path.read_bytes()
    rows = csv_row_count(raw_payload)
    return _stage_and_enqueue(
        "kaggle_csv",
        str(resolved_path),
        raw_payload,
        ".csv",
        rows,
    )


def ingest_olist(data_dir: Path) -> str:
    resolved_dir = data_dir.expanduser().resolve()
    raw_payload, order_count = build_olist_payload(resolved_dir)
    return _stage_and_enqueue(
        "olist",
        str(resolved_dir),
        raw_payload,
        ".json",
        order_count,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Stage and queue one source batch.")
    source_group = parser.add_mutually_exclusive_group()
    source_group.add_argument(
        "--csv",
        type=Path,
        default=PROJECT_ROOT / "data" / "inbox" / "Ecommerce_2000.csv",
        help="Kaggle order CSV with the documented order columns",
    )
    source_group.add_argument(
        "--dummyjson",
        action="store_true",
        help="Fetch a cart batch from the public DummyJSON API",
    )
    source_group.add_argument(
        "--olist",
        action="store_true",
        help="Join the local Olist orders, customers, items, and products CSVs",
    )
    args = parser.parse_args()
    if args.dummyjson:
        ingest_dummyjson()
    elif args.olist:
        ingest_olist(PROJECT_ROOT / "data")
    else:
        ingest_csv(args.csv)
