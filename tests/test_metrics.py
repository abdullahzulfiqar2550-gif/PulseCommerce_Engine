import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

from pulsecommerce.metrics import sustained_backlog
from pulsecommerce.step_04_streams import queue_counts


class MetricsTests(unittest.TestCase):
    def test_queue_before_first_worker_starts(self):
        client = Mock()
        client.xinfo_groups.return_value = []
        client.xlen.return_value = 7
        self.assertEqual(queue_counts(client), (7, 0))

    def test_backlog_requires_two_minutes_of_continuous_high_samples(self):
        now = datetime.now(timezone.utc)
        history = [
            {"time": now - timedelta(seconds=age), "depth": 21}
            for age in range(123, 0, -5)
        ]

        def alert(points):
            return sustained_backlog(points, now, 20, timedelta(minutes=2), timedelta(seconds=15))

        self.assertTrue(alert(history))
        self.assertFalse(alert(history[1:]))
        self.assertFalse(alert(history[:3] + history[-3:]))
        history[10]["depth"] = 20
        self.assertFalse(alert(history))
