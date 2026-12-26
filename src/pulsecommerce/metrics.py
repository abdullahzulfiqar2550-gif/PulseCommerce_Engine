"""Expose pipeline metrics for Prometheus."""

import logging
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from pulsecommerce.config import (
    DLQ_STREAM_NAME, WORKER_HEARTBEAT_PREFIX, database_connection,
)
from pulsecommerce.step_04_streams import queue_counts, redis_client

LOGGER = logging.getLogger(__name__)


def sustained_backlog(
    history: list[dict], now: datetime, threshold: int, window: timedelta, max_gap: timedelta,
) -> bool:
    """Check uninterrupted high readings, including the sample just before the window."""
    previous = now
    for point in reversed(history):
        if point["depth"] <= threshold or previous - point["time"] > max_gap:
            return False
        if now - point["time"] >= window:
            return True
        previous = point["time"]
    return False


def metrics() -> str:
    with redis_client() as client:
        lag, pending = queue_counts(client)
        lines = [
            f"pulse_queue_pending {pending}",
            f"pulse_dlq_entries {client.xlen(DLQ_STREAM_NAME)}",
            f"pulse_workers_active {sum(1 for _ in client.scan_iter(WORKER_HEARTBEAT_PREFIX + '*'))}",
        ]
        if lag is not None:
            lines.append(f"pulse_queue_backlog {lag}")
    with database_connection() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT status, COUNT(*) FROM batches GROUP BY status")
        lines.extend(f'pulse_batches{{status="{status}"}} {count}' for status, count in cursor)
        cursor.execute("SELECT COUNT(*) FROM orders")
        lines.append(f"pulse_orders_committed_total {cursor.fetchone()[0]}")
        cursor.execute("""
            SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY commit_observed_ms) / 1000
            FROM pipeline_metrics WHERE recorded_at >= NOW() - INTERVAL '5 minutes'
        """)
        p95 = cursor.fetchone()[0]
        if p95 is not None:
            lines.append(f"pulse_processing_p95_seconds {p95}")
    return "\n".join(lines) + "\n"


class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        try:
            payload = metrics().encode("utf-8")
        except Exception:
            LOGGER.exception("Could not collect pipeline metrics")
            self.send_error(503)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 9100), MetricsHandler).serve_forever()
