import argparse
import hashlib
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import requests

from pulsecommerce.config import (
    DUMMYJSON_URL, MAX_API_BYTES, MAX_CSV_BYTES, PROJECT_ROOT,
    WC_BOOTSTRAP_HOURS, WC_CONSUMER_KEY, WC_CONSUMER_SECRET, WC_STORE_URL,
)
from pulsecommerce.step_06_database import (
    batch_exists, load_ingestion_checkpoint, mark_batch_queued, register_batch, save_ingestion_checkpoint,
)
from pulsecommerce.step_03_staging import stage_payload
from pulsecommerce.step_04_streams import enqueue_batch, ensure_consumer_group, redis_client
from pulsecommerce.olist_adapter import OLIST_FILES, OLIST_TRANSLATION, build_olist_payload
from pulsecommerce.woocommerce import fetch_order_pages, validate_endpoint

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger("pulsecommerce.step_02_ingest")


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

    with redis_client() as client:
        ensure_consumer_group(client)
        entry_id = enqueue_batch(client, batch_id, source, staged_path, checksum, row_count_hint)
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


def ingest_woocommerce(since: datetime | None = None, until: datetime | None = None) -> list[str]:
    endpoint = validate_endpoint(WC_STORE_URL)
    end = until or datetime.now(timezone.utc).replace(microsecond=0)
    previous = load_ingestion_checkpoint(endpoint) if since is None else None
    # Overlap one second because publication timestamps have second-level precision.
    start = since or (
        previous - timedelta(seconds=1) if previous else end - timedelta(hours=WC_BOOTSTRAP_HOURS)
    )
    batch_ids = []
    for payload, rows in fetch_order_pages(
        endpoint, WC_CONSUMER_KEY, WC_CONSUMER_SECRET, start, end, MAX_API_BYTES
    ):
        batch_ids.append(_stage_and_enqueue("woocommerce", endpoint, payload, ".json", rows))
    if since is None:
        save_ingestion_checkpoint(endpoint, end)
    return batch_ids


def _utc_argument(value: str) -> datetime:
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise argparse.ArgumentTypeError("Use an ISO 8601 timestamp with a UTC offset") from error
    if timestamp.tzinfo is None:
        raise argparse.ArgumentTypeError("The timestamp must include a UTC offset")
    return timestamp.astimezone(timezone.utc)


def ingest_csv(
    csv_path: Path, source_ref: str | None = None, *, skip_seen: bool = False,
) -> str | None:
    resolved_path = csv_path.expanduser().resolve()
    if resolved_path.suffix.lower() != ".csv":
        raise ValueError("The Kaggle input must be a .csv file")
    if not resolved_path.is_file():
        raise FileNotFoundError("CSV file not found: " + str(resolved_path))
    with resolved_path.open("rb") as csv_file:
        raw_payload = csv_file.read(MAX_CSV_BYTES + 1)
    if len(raw_payload) > MAX_CSV_BYTES:
        raise ValueError(
            "CSV exceeds the configured size limit of "
            + str(MAX_CSV_BYTES)
            + " bytes"
        )
    reference = source_ref or str(resolved_path)
    if skip_seen and batch_exists("kaggle_csv", reference, hashlib.sha256(raw_payload).hexdigest()):
        return None
    return _stage_and_enqueue("kaggle_csv", reference, raw_payload, ".csv", None)


def ingest_olist(data_dir: Path) -> str:
    resolved_dir = data_dir.expanduser().resolve()
    names = list(OLIST_FILES.values())
    if (resolved_dir / OLIST_TRANSLATION).is_file():
        names.append(OLIST_TRANSLATION)
    manifest = {}
    with TemporaryDirectory() as directory:
        snapshot = Path(directory)
        for name in names:
            payload = (resolved_dir / name).read_bytes()
            source_id, checksum = stage_payload(payload, suffix=".csv")
            manifest[name] = {"staged_path": source_id + ".csv", "sha256": checksum}
            (snapshot / name).write_bytes(payload)
        manifest_id, _ = stage_payload(json.dumps(manifest).encode("utf-8"))
        raw_payload, order_count = build_olist_payload(snapshot)
    return _stage_and_enqueue(
        "olist",
        "olist_manifest:" + manifest_id + ".json",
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
    source_group.add_argument("--woocommerce", action="store_true", help="Import real orders using WooCommerce REST API")
    parser.add_argument("--since", type=_utc_argument, help="Optional WooCommerce backfill start time")
    parser.add_argument("--until", type=_utc_argument, help="Optional WooCommerce backfill end time")
    args = parser.parse_args()
    if (args.since or args.until) and not args.woocommerce:
        parser.error("--since and --until require --woocommerce")
    if args.until and not args.since:
        parser.error("--until requires --since")
    if args.woocommerce:
        ingest_woocommerce(args.since, args.until)
    elif args.dummyjson:
        ingest_dummyjson()
    elif args.olist:
        ingest_olist(PROJECT_ROOT / "data")
    else:
        ingest_csv(args.csv)
