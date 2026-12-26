import json
import os
import subprocess
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from psycopg2 import OperationalError, sql
from test_source_preservation import woo_order
from redis.exceptions import ConnectionError as RedisConnectionError

from pulsecommerce import step_09_benchmark as benchmark, config, step_06_database as database, step_02_ingest as ingest, step_07_reconcile as reconcile, step_08_replay as replay, step_03_staging as staging, step_04_streams as streams, step_05_worker as worker


@unittest.skipUnless(os.getenv("PULSE_INTEGRATION") == "1", "requires local Redis and PostgreSQL")
class RecoveryIntegrationTests(unittest.TestCase):
    def setUp(self):
        suffix = uuid4().hex
        self.schema = "test_" + suffix
        self.stream = "test:raw:" + suffix
        self.dlq = "test:dlq:" + suffix
        self.redis = streams.redis_client()
        self.connect = config.database_connection
        with self.connect() as conn, conn.cursor() as cursor:
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema)))
        self.addCleanup(self.cleanup_schema)
        self.addCleanup(self.redis.close)
        self.addCleanup(self.redis.delete, self.stream, self.dlq, self.dlq + ':by_batch')
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        for module in (config, staging):
            self.enterContext(patch.object(module, "STAGING_ROOT", Path(tmp)))
        for module in (streams, reconcile, worker):
            self.enterContext(patch.object(module, "STREAM_NAME", self.stream))
        for module in (worker, replay, reconcile):
            self.enterContext(patch.object(module, "DLQ_STREAM_NAME", self.dlq))
        for module in (database, replay, benchmark):
            self.enterContext(patch.object(module, "database_connection", self.open_test_database))
        self.enterContext(patch.object(reconcile, "CLAIM_IDLE_MS", 0))
        database.initialize_schema()

    def open_test_database(self):
        connection = self.connect()
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(self.schema)))
        return connection

    def cleanup_schema(self):
        with self.connect() as conn, conn.cursor() as cursor:
            cursor.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))

    def queue_cart(self):
        payload = json.dumps({"carts": [{
            "id": 11, "userId": 1, "total": 10, "discountedTotal": 10,
            "products": [{"id": 5, "title": "Sample", "price": 10,
                          "quantity": 1, "total": 10, "discountedTotal": 10}],
        }]}).encode()
        return ingest._stage_and_enqueue("dummyjson", "test", payload, ".json", 1)

    def claim(self):
        return self.redis.xreadgroup(
            config.CONSUMER_GROUP, "first", {self.stream: ">"}, count=1
        )[0][1][0]

    def assert_finished_once(self, batch_id):
        with self.open_test_database() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT status FROM batches WHERE batch_id = %s", (batch_id,))
            self.assertEqual(("done",), cursor.fetchone())
            cursor.execute("SELECT (SELECT count(*) FROM orders), "
                           "(SELECT count(*) FROM order_items), "
                           "(SELECT count(*) FROM pipeline_metrics)")
            self.assertEqual((1, 1, 1), cursor.fetchone())
        self.assertEqual(0, self.redis.xpending(self.stream, config.CONSUMER_GROUP)["pending"])

    def test_commit_then_failed_ack_is_reclaimed_without_duplicate_metrics(self):
        batch_id = self.queue_cart()
        entry_id, fields = self.claim()
        with patch.object(self.redis, "xack", side_effect=RedisConnectionError("test")):
            worker._handle_entry(self.redis, "first", entry_id, fields)
        _, entries, *_ = self.redis.xautoclaim(
            self.stream, config.CONSUMER_GROUP, "second", 0, "0-0", count=1
        )
        worker._handle_entry(self.redis, "second", *entries[0])
        self.assert_finished_once(batch_id)

    def test_reconciliation_recovers_missing_queued_entry(self):
        batch_id = self.queue_cart()
        entry_id = self.redis.xrange(self.stream)[0][0]
        self.redis.xdel(self.stream, entry_id)
        self.assertEqual(1, reconcile.reconcile_pending_batches())
        self.assertEqual(0, reconcile.reconcile_pending_batches())
        worker._handle_entry(self.redis, "first", *self.claim())
        self.assert_finished_once(batch_id)

    def test_dead_letter_cannot_be_reopened_by_an_old_delivery(self):
        batch_id = self.queue_cart()
        entry = self.claim()
        database.mark_batch_error(batch_id, "dead_letter", "invalid input")
        worker._handle_entry(self.redis, "first", *entry)
        self.assertFalse(database.mark_batch_error(batch_id, "failed", "late failure"))
        self.assertIsNone(database.persist_batch(batch_id, "late", "second", [], 0))
        with self.open_test_database() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT status, attempt_count, last_error FROM batches")
            self.assertEqual(("dead_letter", 0, "invalid input"), cursor.fetchone())
        self.assertEqual(0, self.redis.xpending(self.stream, config.CONSUMER_GROUP)["pending"])

    def test_duplicate_line_rolls_back_entire_batch(self):
        order = woo_order()
        order["line_items"] *= 2
        payload = json.dumps({"store": "test", "orders": [order]}).encode()
        ingest._stage_and_enqueue("woocommerce", "test", payload, ".json", 1)
        with patch.object(worker, "MAX_DELIVERIES", 1):
            worker._handle_entry(self.redis, "first", *self.claim())
        with self.open_test_database() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT status, (SELECT count(*) FROM orders), "
                           "(SELECT count(*) FROM pipeline_metrics) FROM batches")
            self.assertEqual(("dead_letter", 0, 0), cursor.fetchone())

    def test_invalid_csv_is_staged_and_dead_lettered(self):
        path = config.STAGING_ROOT / "invalid.csv"
        path.write_bytes(b"wrong,columns\r\n1,2\r\n")
        batch_id = ingest.ingest_csv(path)
        entry_id, fields = self.claim()
        worker._handle_entry(self.redis, "first", entry_id, fields)
        for attempt in range(2, config.MAX_DELIVERIES + 1):
            _, entries, *_ = self.redis.xautoclaim(
                self.stream, config.CONSUMER_GROUP, "retry", 0, "0-0", count=1
            )
            worker._handle_entry(self.redis, "retry", *entries[0])
        self.assertEqual(0, self.redis.xpending(self.stream, config.CONSUMER_GROUP)["pending"])
        self.assertEqual(batch_id, self.redis.xrange(self.dlq)[0][1]["batch_id"])
        self.assertEqual(path.read_bytes(), (config.STAGING_ROOT / fields["staged_path"]).read_bytes())

        corrected = config.STAGING_ROOT / "corrected.csv"
        corrected.write_text(
            "OrderID,CustomerID,OrderDate,ProductCategory,ProductSubCategory,UnitPrice,Quantity,TotalAmount\n"
            "corrected,customer,2026-12-08,General,Product,10,1,10\n",
            encoding="utf-8",
        )
        replayed = replay.replay(self.redis.xrange(self.dlq)[0][0], corrected)
        worker._handle_entry(self.redis, "first", *self.claim())
        self.assert_finished_once(replayed)

    def test_direct_benchmark_counts_actual_insertions(self):
        result = benchmark.run("direct", rate=2, duration=1, batch_size=2, drain_timeout=1)
        self.assertEqual(2, result["orders_offered"])
        self.assertEqual(2, result["orders_accepted"])
        self.assertEqual(2, result["orders_committed"])
        self.assertEqual(0, result["batches_outstanding"])
        self.assertGreater(result["processing_ms"]["p95"], 0)

    def test_crashed_worker_leaves_claim_for_another_consumer(self):
        batch_id = self.queue_cart()
        worker_id = self.schema + "_crash"
        self.addCleanup(self.redis.delete, config.WORKER_HEARTBEAT_PREFIX + worker_id)
        script = (
            "import sys; from pulsecommerce import step_04_streams as streams, step_05_worker as worker; "
            "streams.STREAM_NAME = worker.STREAM_NAME = sys.argv[1]; "
            "worker.run_worker(sys.argv[2], exit_after_claim=True)"
        )
        result = subprocess.run(
            [sys.executable, "-c", script, self.stream, worker_id],
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(86, result.returncode, result.stderr)
        self.assertEqual(1, self.redis.xpending(self.stream, config.CONSUMER_GROUP)["pending"])
        _, entries, *_ = self.redis.xautoclaim(
            self.stream, config.CONSUMER_GROUP, "replacement", 0, "0-0", count=1
        )
        worker._handle_entry(self.redis, "replacement", *entries[0])
        self.assert_finished_once(batch_id)


    def test_woocommerce_page_persists_business_fields_and_replays_without_duplicates(self):
        store = "https://shop.example.invalid/wp-json/wc/v3/orders"
        payload = json.dumps({"store": store, "orders": [woo_order()]}).encode()
        first = ingest._stage_and_enqueue("woocommerce", store, payload, ".json", 1)
        worker._handle_entry(self.redis, "first", *self.claim())
        self.assert_finished_once(first)

        ingest._stage_and_enqueue("woocommerce", store, payload, ".json", 1)
        worker._handle_entry(self.redis, "first", *self.claim())
        with self.open_test_database() as conn, conn.cursor() as cursor:
            cursor.execute("""
                SELECT o.source, o.tax_total, o.shipping_total, i.sku
                FROM orders o JOIN order_items i ON i.order_id = o.id
            """)
            self.assertEqual(cursor.fetchall(), [("woocommerce", Decimal("2.00"), Decimal("5.00"), "SKU-9")])
            cursor.execute("SELECT SUM(rows_processed) FROM pipeline_metrics")
            self.assertEqual(cursor.fetchone(), (1,))


    def test_reconciliation_finalizes_an_already_dead_lettered_batch(self):
        path = config.STAGING_ROOT / "bad.csv"
        path.write_text("wrong,columns\n", encoding="utf-8")
        batch_id = ingest.ingest_csv(path)

        def fail_status_update(batch_id, status, message):
            if status == "dead_letter":
                raise OperationalError("test database outage after Redis acknowledgement")
            return database.mark_batch_error(batch_id, status, message)

        with (
            patch.object(worker, "MAX_DELIVERIES", 1),
            patch.object(worker, "mark_batch_error", side_effect=fail_status_update),
        ):
            worker._handle_entry(self.redis, "first", *self.claim())
        self.assertEqual(0, self.redis.xpending(self.stream, config.CONSUMER_GROUP)["pending"])
        self.assertEqual(1, self.redis.xlen(self.dlq))
        self.assertEqual(0, reconcile.reconcile_pending_batches())
        self.assertEqual(1, self.redis.xlen(self.stream))
        with self.open_test_database() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT status FROM batches WHERE batch_id = %s", (batch_id,))
            self.assertEqual(("dead_letter",), cursor.fetchone())
