import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pulsecommerce import config
from pulsecommerce.step_03_staging import read_staged_payload, stage_payload


class StagingTests(unittest.TestCase):
    def test_stages_payload_atomically_and_verifies_checksum(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            with patch("pulsecommerce.step_03_staging.STAGING_ROOT", root):
                with patch("pulsecommerce.config.STAGING_ROOT", root):
                    batch_id, checksum = stage_payload(b'{"carts":[]}')
                    self.assertEqual(checksum, hashlib.sha256(b'{"carts":[]}').hexdigest())
                    self.assertEqual(
                        read_staged_payload(batch_id + ".json", checksum),
                        b'{"carts":[]}',
                    )
                    self.assertFalse((root / (batch_id + ".tmp")).exists())

    def test_rejects_checksum_mismatch(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            with patch("pulsecommerce.step_03_staging.STAGING_ROOT", root):
                with patch("pulsecommerce.config.STAGING_ROOT", root):
                    batch_id, _ = stage_payload(b"original")
                    with self.assertRaisesRegex(ValueError, "checksum"):
                        read_staged_payload(batch_id + ".json", "0" * 64)

    def test_rejects_path_traversal(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            with patch.object(config, "STAGING_ROOT", Path(temporary_directory)):
                for path in ("..\\outside.json", "../outside.json", str(Path(temporary_directory).resolve())):
                    with self.subTest(path=path), self.assertRaisesRegex(ValueError, "outside"):
                        config.staging_path(path)


if __name__ == "__main__":
    unittest.main()
