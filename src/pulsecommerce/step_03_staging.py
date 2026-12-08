import hashlib
import os
import uuid
from pathlib import Path

from pulsecommerce.config import STAGING_ROOT


def stage_payload(payload: bytes, suffix: str = ".json") -> tuple[str, str]:
    if suffix not in {".json", ".csv"}:
        raise ValueError("Staged payloads must be JSON or CSV")

    STAGING_ROOT.mkdir(parents=True, exist_ok=True)
    batch_id = str(uuid.uuid4())
    relative_path = batch_id + suffix
    final_path = STAGING_ROOT / relative_path
    temporary_path = STAGING_ROOT / (batch_id + ".tmp")
    checksum = hashlib.sha256(payload).hexdigest()

    try:
        with temporary_path.open("xb") as staged_file:
            staged_file.write(payload)
            staged_file.flush()
            os.fsync(staged_file.fileno())
        os.replace(temporary_path, final_path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise

    return batch_id, checksum


def read_staged_payload(relative_path: str, expected_checksum: str) -> bytes:
    from pulsecommerce.config import staging_path

    path: Path = staging_path(relative_path)
    payload = path.read_bytes()
    actual_checksum = hashlib.sha256(payload).hexdigest()
    if actual_checksum != expected_checksum:
        raise ValueError("Staged payload checksum does not match batch metadata")
    return payload
