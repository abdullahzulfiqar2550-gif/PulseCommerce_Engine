import unittest
from unittest.mock import Mock, patch

from pulsecommerce import step_05_worker as worker
from pulsecommerce.config import WORKER_HEARTBEAT_PREFIX, WORKER_STOP_PREFIX


class WorkerTests(unittest.TestCase):
    def test_process_entry_passes_start_time_for_full_processing_metric(self):
        client = Mock()
        fields = {
            "batch_id": "batch-1",
            "staged_path": "wrong.json",
            "checksum": "wrong",
            "source": "synthetic",
        }
        orders = [{"source_order_id": "order-1"}]

        with (
            patch("pulsecommerce.step_05_worker.time.perf_counter", return_value=123.45),
            patch.object(worker, "mark_batch_processing", return_value=("dummyjson", "batch-1.json", "checksum")),
            patch.object(worker, "read_staged_payload", return_value=b"{}") as read,
            patch("pulsecommerce.step_05_worker.normalize_dummyjson", return_value=orders),
            patch("pulsecommerce.step_05_worker.persist_batch", return_value=25.0) as persist,
        ):
            worker.process_entry(client, "worker-test", "1-0", fields)

        read.assert_called_once_with("batch-1.json", "checksum")
        persist.assert_called_once_with(
            "batch-1",
            "checksum",
            "worker-test",
            orders,
            123.45,
        )
        client.xack.assert_called_once()

    def test_stop_request_exits_loop_and_cleans_worker_keys(self):
        client = Mock()
        client.get.return_value = "1"
        heartbeat_thread = Mock()

        with (
            patch("pulsecommerce.step_05_worker.redis_client", return_value=client),
            patch("pulsecommerce.step_05_worker.ensure_consumer_group"),
            patch(
                "pulsecommerce.step_05_worker.threading.Thread",
                return_value=heartbeat_thread,
            ),
        ):
            worker.run_worker("worker-test")

        client.get.assert_called_once_with(WORKER_STOP_PREFIX + "worker-test")
        client.delete.assert_called_once_with(
            WORKER_HEARTBEAT_PREFIX + "worker-test",
            WORKER_STOP_PREFIX + "worker-test",
        )
        client.xreadgroup.assert_not_called()
        heartbeat_thread.start.assert_called_once()
        heartbeat_thread.join.assert_called_once()


if __name__ == "__main__":
    unittest.main()
