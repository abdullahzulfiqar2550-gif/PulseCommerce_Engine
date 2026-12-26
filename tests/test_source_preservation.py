import json
import tempfile
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from pulsecommerce import download_kaggle, step_02_ingest as ingest, olist_adapter, step_03_staging as staging, woocommerce


class SourcePreservationTests(unittest.TestCase):
    def test_download_copies_original_csv_bytes(self):
        raw = b"OrderID,CustomerID\r\n0007,0009\r\n"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cached_csv = root / "cached.csv"
            cached_csv.write_bytes(raw)
            with (
                patch.object(download_kaggle, "PROJECT_ROOT", root),
                patch.object(download_kaggle.kagglehub, "dataset_download", return_value=str(cached_csv)),
            ):
                inbox_file = download_kaggle.download_csv()
            self.assertEqual(raw, inbox_file.read_bytes())

    def test_olist_manifest_references_verifiable_raw_inputs(self):
        files = {
            "orders": b"order_id,customer_id,order_status,order_purchase_timestamp\r\no1,c1,delivered,2018-01-01 10:00:00\r\n",
            "customers": b"customer_id,customer_unique_id\r\nc1,customer\r\n",
            "items": b"order_id,order_item_id,product_id,price,freight_value\r\no1,1,p1,10,1\r\n",
            "products": b"product_id,product_category_name\r\np1,basic\r\n",
        }
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            raw_dir = root / "raw"
            for key, data in files.items():
                (root / olist_adapter.OLIST_FILES[key]).write_bytes(data)
            with (
                patch.object(staging, "STAGING_ROOT", raw_dir),
                patch.object(ingest, "_stage_and_enqueue") as enqueue,
            ):
                ingest.ingest_olist(root)
            source, source_ref, derived, suffix, count = enqueue.call_args.args
            self.assertEqual(("olist", ".json", 1), (source, suffix, count))
            manifest = json.loads((raw_dir / source_ref.split(":", 1)[1]).read_bytes())
            for key, data in files.items():
                record = manifest[olist_adapter.OLIST_FILES[key]]
                self.assertEqual(data, (raw_dir / record["staged_path"]).read_bytes())
            self.assertEqual("o1", olist_adapter.normalize_olist(derived)[0]["source_order_id"])


def woo_order(order_id=101):
    return {
        "id": order_id,
        "customer_id": 42,
        "date_created_gmt": "2026-12-08T06:00:00",
        "currency": "USD",
        "status": "processing",
        "discount_total": "3.00",
        "shipping_total": "5.00",
        "total_tax": "2.00",
        "total": "24.00",
        "billing": {"email": "private@example.invalid"},
        "line_items": [{
            "id": 7, "product_id": 8, "variation_id": 9, "sku": "SKU-9",
            "name": "Product", "quantity": 2, "subtotal": "20.00", "total": "17.00",
            "meta_data": [{"value": "Private item note"}],
        }],
    }


class WooCommerceSourceTests(unittest.TestCase):
    def test_missing_page_does_not_advance_checkpoint(self):
        with (
            patch.object(ingest, "WC_STORE_URL", "https://shop.example.invalid"),
            patch.object(ingest, "WC_CONSUMER_KEY", "test"),
            patch.object(ingest, "WC_CONSUMER_SECRET", "test"),
            patch.object(ingest, "load_ingestion_checkpoint", return_value=None),
            patch.object(ingest, "save_ingestion_checkpoint") as save,
            patch.object(ingest, "_stage_and_enqueue") as enqueue,
            patch.object(woocommerce.requests, "Session") as session,
        ):
            response = session.return_value.__enter__.return_value.get.return_value.__enter__.return_value
            response.status_code = 200
            response.headers = {"X-WP-TotalPages": "2"}
            response.iter_content.side_effect = [[json.dumps([woo_order()]).encode()], [b"[]"]]
            with self.assertRaisesRegex(ValueError, "pagination"):
                ingest.ingest_woocommerce()
        enqueue.assert_called_once()
        save.assert_not_called()

    def test_import_pages_uses_read_only_endpoint_and_stages_allowed_fields(self):
        endpoint = "https://shop.example.invalid/wp-json/wc/v3/orders"
        since = datetime(2026, 12, 7, tzinfo=timezone.utc)
        until = datetime(2026, 12, 8, 12, tzinfo=timezone.utc)
        with patch("pulsecommerce.woocommerce.requests.Session") as session_factory:
            request = session_factory.return_value.__enter__.return_value.get
            response = request.return_value.__enter__.return_value
            response.status_code = 200
            response.headers = {"X-WP-TotalPages": "2"}
            response.iter_content.side_effect = [
                [json.dumps([woo_order(101)]).encode()],
                [json.dumps([woo_order(102)]).encode()],
            ]
            pages = list(woocommerce.fetch_order_pages(endpoint, "key", "secret", since, until, 10000))

        self.assertEqual([call.kwargs["params"]["page"] for call in request.call_args_list], [1, 2])
        self.assertEqual(request.call_args.kwargs["auth"], ("key", "secret"))
        self.assertFalse(request.call_args.kwargs["allow_redirects"])
        self.assertIn("line_items", request.call_args.kwargs["params"]["_fields"])
        for payload, count in pages:
            self.assertEqual(count, 1)
            order = json.loads(payload)["orders"][0]
            self.assertNotIn("billing", order)
            self.assertNotIn("meta_data", order["line_items"][0])
            record = woocommerce.normalize_woocommerce(payload)[0]
            self.assertEqual(record["tax_total"], Decimal("2.00"))
            self.assertEqual(record["shipping_total"], Decimal("5.00"))
            self.assertEqual(record["items"][0]["sku"], "SKU-9")
            self.assertEqual(record["order_time_utc"].tzinfo, timezone.utc)

    def test_failed_page_does_not_advance_warehouse_checkpoint(self):
        def pages(*_):
            yield b"first page", 1
            raise RuntimeError("second page unavailable")

        with (
            patch.object(ingest, "WC_STORE_URL", "https://shop.example.invalid"),
            patch.object(ingest, "load_ingestion_checkpoint", return_value=None),
            patch.object(ingest, "fetch_order_pages", side_effect=pages),
            patch.object(ingest, "_stage_and_enqueue", return_value="batch-id") as queue,
            patch.object(ingest, "save_ingestion_checkpoint") as save_checkpoint,
        ):
            with self.assertRaisesRegex(RuntimeError, "second page"):
                ingest.ingest_woocommerce()
        queue.assert_called_once()
        save_checkpoint.assert_not_called()

    def test_store_identity_prevents_collisions(self):
        record = woo_order()
        first = json.dumps({"store": "https://first.example.invalid", "orders": [record]})
        second = json.dumps({"store": "https://second.example.invalid", "orders": [record]})
        self.assertNotEqual(
            woocommerce.normalize_woocommerce(first.encode())[0]["id"],
            woocommerce.normalize_woocommerce(second.encode())[0]["id"],
        )


class WooCommercePollingTests(unittest.TestCase):
    def test_empty_poll_backs_off_and_received_orders_reset_normal_interval(self):
        from pulsecommerce import step_01_scheduler as scheduler

        poll = scheduler.WooCommercePoll(60)
        with (
            patch.object(scheduler.time, "monotonic", return_value=1000) as clock,
            patch.object(scheduler, "uniform", return_value=0),
            patch.object(scheduler, "ingest_woocommerce", side_effect=[[], ["batch-id"]]) as ingest,
        ):
            poll.run_if_due()
            self.assertEqual(poll.next_poll, 1120)
            clock.return_value = 1119
            poll.run_if_due()
            self.assertEqual(ingest.call_count, 1)
            clock.return_value = 1120
            poll.run_if_due()
            self.assertEqual(ingest.call_count, 2)
            self.assertEqual(poll.next_poll, 1180)

    def test_rate_limit_and_auth_errors_delay_the_next_store_request(self):
        from pulsecommerce import step_01_scheduler as scheduler

        for status, retry_after, expected in ((429, "1800", 2800), (401, None, 1900)):
            with self.subTest(status=status):
                poll = scheduler.WooCommercePoll(60)
                with (
                    patch.object(scheduler.time, "monotonic", return_value=1000),
                    patch.object(scheduler, "uniform", return_value=0),
                    patch.object(
                        scheduler, "ingest_woocommerce",
                        side_effect=woocommerce.WooCommerceHTTPError(status, retry_after),
                    ) as ingest,
                ):
                    poll.run_if_due()
                    poll.run_if_due()
                    self.assertEqual(poll.next_poll, expected)
                    self.assertEqual(ingest.call_count, 1)
