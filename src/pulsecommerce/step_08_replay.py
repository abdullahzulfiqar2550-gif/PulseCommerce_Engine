"""Replay a selected dead-letter entry as a new batch."""

import argparse
from pathlib import Path

from pulsecommerce.config import DLQ_STREAM_NAME, database_connection
from pulsecommerce.step_02_ingest import _stage_and_enqueue, ingest_csv
from pulsecommerce.step_03_staging import read_staged_payload
from pulsecommerce.step_04_streams import redis_client


def replay(dlq_id: str, corrected_csv: Path | None = None) -> str:
    with redis_client() as client:
        entry = client.xrange(DLQ_STREAM_NAME, min=dlq_id, max=dlq_id, count=1)
    if not entry or entry[0][0] != dlq_id:
        raise ValueError("Dead-letter entry not found")
    batch_id = entry[0][1].get("batch_id")
    with database_connection() as conn, conn.cursor() as cursor:
        cursor.execute(
            "SELECT source, staged_path, sha256, row_count_hint FROM batches WHERE batch_id::text = %s",
            (batch_id,),
        )
        record = cursor.fetchone()
    if record is None:
        raise ValueError("Dead-letter batch has no staged metadata")
    source, staged_path, checksum, rows = record
    if corrected_csv is not None:
        if source != "kaggle_csv":
            raise ValueError("A corrected CSV can only replace a Kaggle CSV payload")
        replay_id = ingest_csv(corrected_csv, source_ref="replay:" + dlq_id)
        if replay_id is None:
            raise ValueError("Corrected CSV was not queued")
        return replay_id
    try:
        payload = read_staged_payload(staged_path, checksum)
    except FileNotFoundError as error:
        remedy = "Restore the original staged file or re-import the source."
        if source == "kaggle_csv":
            remedy += " To replay with a replacement file, pass --corrected-csv."
        raise ValueError(f"Staged payload is missing for batch {batch_id}. {remedy}") from error
    return _stage_and_enqueue(source, "replay:" + dlq_id, payload, Path(staged_path).suffix, rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dlq_id")
    parser.add_argument("--corrected-csv", type=Path)
    args = parser.parse_args()
    try:
        print(replay(args.dlq_id, args.corrected_csv))
    except (ValueError, FileNotFoundError) as error:
        parser.exit(1, f"Replay failed: {error}\n")
