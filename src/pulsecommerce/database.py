from pathlib import Path
from time import perf_counter
from typing import Any

from pulsecommerce.config import database_connection


def initialize_schema() -> None:
    schema = (Path(__file__).parent / "schema.sql").read_text(encoding="utf-8")
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(schema)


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
) -> float:
    with database_connection() as connection:
        with connection.cursor() as cursor:
            for order in orders:
                cursor.execute(
                    """
                    INSERT INTO orders (
                        id, source, source_order_id, customer_ref, order_time_utc,
                        currency, subtotal, discount_total, grand_total, status,
                        batch_id, raw_checksum
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (source, source_order_id) DO NOTHING
                    """,
                    (
                        order["id"],
                        order["source"],
                        order["source_order_id"],
                        order["customer_ref"],
                        order["order_time_utc"],
                        order["currency"],
                        order["subtotal"],
                        order["discount_total"],
                        order["grand_total"],
                        order["status"],
                        batch_id,
                        checksum,
                    ),
                )
                order_id = order["id"]
                for item in order["items"]:
                    cursor.execute(
                        """
                        INSERT INTO order_items (
                            order_id, source_line_id, product_ref, product_name,
                            quantity, unit_price, discount_amount, line_total
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (order_id, source_line_id) DO NOTHING
                        """,
                        (
                            order_id,
                            item["source_line_id"],
                            item["product_ref"],
                            item["product_name"],
                            item["quantity"],
                            item["unit_price"],
                            item["discount_amount"],
                            item["line_total"],
                        ),
                    )

            cursor.execute(
                """
                UPDATE batches
                SET status = 'done', completed_at = NOW(), last_error = NULL,
                    worker_id = %s
                WHERE batch_id = %s
                """,
                (worker_id, batch_id),
            )
            processing_time_ms = (perf_counter() - started_at) * 1000
            cursor.execute(
                """
                INSERT INTO pipeline_metrics
                    (batch_id, worker_id, rows_processed, processing_time_ms)
                VALUES (%s, %s, %s, %s)
                """,
                (batch_id, worker_id, len(orders), processing_time_ms),
            )
    return processing_time_ms


def mark_batch_queued(batch_id: str, entry_id: str) -> None:
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE batches
                SET status = 'queued', redis_entry_id = %s
                WHERE batch_id = %s AND status = 'pending'
                """,
                (entry_id, batch_id),
            )


def mark_batch_processing(batch_id: str, worker_id: str) -> None:
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE batches
                SET status = 'processing', processing_at = NOW(),
                    attempt_count = attempt_count + 1, worker_id = %s
                WHERE batch_id = %s
                """,
                (worker_id, batch_id),
            )


def mark_batch_error(batch_id: str, status: str, message: str) -> None:
    if status not in {"failed", "dead_letter"}:
        raise ValueError("Batch error status must be failed or dead_letter")
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE batches
                SET status = %s, last_error = %s
                WHERE batch_id = %s
                """,
                (status, message[:2000], batch_id),
            )


def pending_batches() -> list[tuple[str, str, str, str, int]]:
    with database_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT batch_id::text, source, staged_path, sha256, COALESCE(row_count_hint, 0)
                FROM batches
                WHERE status = 'pending'
                ORDER BY created_at
                """
            )
            return cursor.fetchall()
