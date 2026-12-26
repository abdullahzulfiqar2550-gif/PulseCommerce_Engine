import logging
from datetime import datetime
from pathlib import Path
from time import perf_counter
from typing import Any

from psycopg2 import Error as DatabaseError
from psycopg2.extras import execute_values

from pulsecommerce.config import DB_INSERT_PAGE_SIZE, database_connection

LOGGER = logging.getLogger(__name__)


def initialize_schema() -> None:
    schema = (Path(__file__).parent / "schema.sql").read_text(encoding="utf-8")
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(schema)


def load_ingestion_checkpoint(source_ref: str) -> datetime | None:
    with database_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT completed_through FROM ingestion_checkpoints WHERE source_ref = %s",
            (source_ref,),
        )
        row = cursor.fetchone()
        return row[0] if row else None


def save_ingestion_checkpoint(source_ref: str, through: datetime) -> None:
    with database_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO ingestion_checkpoints (source_ref, completed_through)
            VALUES (%s, %s)
            ON CONFLICT (source_ref) DO UPDATE SET completed_through =
                GREATEST(ingestion_checkpoints.completed_through, EXCLUDED.completed_through)
            """,
            (source_ref, through),
        )


def batch_exists(source: str, source_ref: str, checksum: str) -> bool:
    with database_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT 1 FROM batches WHERE source = %s AND source_ref = %s AND sha256 = %s LIMIT 1",
            (source, source_ref, checksum),
        )
        return cursor.fetchone() is not None


def register_batch(
    batch_id: str,
    source: str,
    staged_path: str,
    checksum: str,
    row_count_hint: int | None,
    source_ref: str | None = None,
) -> None:
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO batches
                    (batch_id, source, source_ref, staged_path, sha256, row_count_hint)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (batch_id) DO NOTHING
                """,
                (batch_id, source, source_ref, staged_path, checksum, row_count_hint),
            )


def persist_batch(
    batch_id: str,
    checksum: str,
    worker_id: str,
    orders: list[dict[str, Any]],
    started_at: float,
) -> float | None:
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT status, source, sha256 FROM batches WHERE batch_id = %s FOR UPDATE",
                (batch_id,),
            )
            batch = cursor.fetchone()
            if batch is None:
                raise ValueError("Batch is not registered: " + batch_id)
            status, source, registered_checksum = batch
            if status in ("done", "dead_letter"):
                return None
            if checksum != registered_checksum or any(order["source"] != source for order in orders):
                raise ValueError("Orders do not match the registered batch")
            if len({order["id"] for order in orders}) != len(orders):
                raise ValueError("Duplicate order in the same batch")

            order_rows = [
                (
                    order["id"], order["source"], order["source_order_id"],
                    order["customer_ref"], order["order_time_utc"],
                    order["currency"], order["subtotal"], order["discount_total"],
                    order.get("tax_total"), order.get("shipping_total"),
                    order["grand_total"], order["status"], batch_id, checksum,
                )
                for order in orders
            ]
            inserted = execute_values(
                cursor,
                """
                INSERT INTO orders (
                    id, source, source_order_id, customer_ref, order_time_utc,
                    currency, subtotal, discount_total, tax_total, shipping_total,
                    grand_total, status,
                    batch_id, raw_checksum
                ) VALUES %s
                ON CONFLICT (source, source_order_id) DO NOTHING
                RETURNING id::text
                """,
                order_rows,
                page_size=DB_INSERT_PAGE_SIZE,
                fetch=True,
            )
            inserted_ids = {order_id for (order_id,) in inserted}
            # Only new orders get items. A duplicate line within a new order
            # must fail the transaction instead of silently dropping revenue.
            item_rows = [
                (
                    order["id"], item["source_line_id"], item["product_ref"], item.get("sku"),
                    item["product_name"], item["quantity"], item["unit_price"],
                    item["discount_amount"], item["line_total"],
                )
                for order in orders
                if order["id"] in inserted_ids
                for item in order["items"]
            ]
            execute_values(
                cursor,
                """
                INSERT INTO order_items (
                    order_id, source_line_id, product_ref, sku, product_name, quantity,
                    unit_price, discount_amount, line_total
                ) VALUES %s
                """,
                item_rows,
                page_size=DB_INSERT_PAGE_SIZE,
            )

            cursor.execute(
                """
                UPDATE batches
                SET status = 'done', completed_at = clock_timestamp(), last_error = NULL,
                    worker_id = %s
                WHERE batch_id = %s
                """,
                (worker_id, batch_id),
            )
            processing_time_ms = (perf_counter() - started_at) * 1000
            cursor.execute(
                """
                INSERT INTO pipeline_metrics
                    (batch_id, worker_id, rows_processed, processing_time_ms, recorded_at)
                VALUES (%s, %s, %s, %s, clock_timestamp())
                RETURNING metric_id
                """,
                (batch_id, worker_id, len(inserted), processing_time_ms),
            )
            metric_id = cursor.fetchone()[0]
    commit_observed_ms = (perf_counter() - started_at) * 1000
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute(
                "UPDATE pipeline_metrics SET commit_observed_ms = %s WHERE metric_id = %s",
                (commit_observed_ms, metric_id),
            )
    except DatabaseError:
        LOGGER.exception("Could not record commit latency for completed batch %s", batch_id)
    return commit_observed_ms


def mark_batch_queued(batch_id: str, entry_id: str) -> None:
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE batches
                SET status = CASE WHEN status = 'pending' THEN 'queued' ELSE status END,
                    redis_entry_id = %s
                WHERE batch_id = %s AND status NOT IN ('done', 'dead_letter')
                """,
                (entry_id, batch_id),
            )


def mark_batch_processing(batch_id: str, worker_id: str) -> tuple[str, str, str] | None:
    """Return the registered source, file and checksum, or None for a terminal batch."""
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE batches
                SET status = 'processing', processing_at = NOW(),
                    attempt_count = attempt_count + 1, worker_id = %s
                WHERE batch_id = %s AND status NOT IN ('done', 'dead_letter')
                RETURNING source, staged_path, sha256
                """,
                (worker_id, batch_id),
            )
            record = cursor.fetchone()
            if record:
                return record
            cursor.execute("SELECT status FROM batches WHERE batch_id = %s", (batch_id,))
            if cursor.fetchone() is None:
                raise ValueError("Batch is not registered: " + batch_id)
            return None


def mark_batch_error(batch_id: str, status: str, message: str) -> bool:
    if status not in {"failed", "dead_letter"}:
        raise ValueError("Batch error status must be failed or dead_letter")
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE batches
                SET status = %s, last_error = %s
                WHERE batch_id = %s AND status NOT IN ('done', 'dead_letter')
                """,
                (status, message[:2000], batch_id),
            )
            if cursor.rowcount:
                return True
            cursor.execute("SELECT status FROM batches WHERE batch_id = %s", (batch_id,))
            # Unknown batch IDs can still be recorded in the Redis dead-letter stream.
            return cursor.fetchone() is None


def recoverable_batches(stale_after_ms: int) -> list[tuple[str, str, str, str, int, str | None]]:
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT batch_id::text, source, staged_path, sha256,
                       COALESCE(row_count_hint, 0), redis_entry_id
                FROM batches
                WHERE status IN ('pending', 'queued', 'processing', 'failed')
                  AND COALESCE(processing_at, created_at)
                      <= NOW() - %s * INTERVAL '1 millisecond'
                ORDER BY created_at
                """,
                (stale_after_ms,),
            )
            return cursor.fetchall()
