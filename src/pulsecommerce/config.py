import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

STAGING_ROOT = Path(
    os.getenv("STAGING_ROOT", str(PROJECT_ROOT / "data" / "staging" / "raw"))
).resolve()
REDIS_HOST = os.getenv("PULSE_REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("PULSE_REDIS_PORT", "6380"))
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("PULSE_DB_PORT", "5434"))
DB_NAME = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "pulsecommerce_db"))
DB_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "pulse_admin"))
DB_PASSWORD = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", ""))
DUMMYJSON_URL = os.getenv("DUMMYJSON_URL", "https://dummyjson.com/carts")

STREAM_NAME = "pulse:orders:raw"
DLQ_STREAM_NAME = "pulse:orders:dlq"
CONSUMER_GROUP = "pulse-transformers"
MAX_DELIVERIES = int(os.getenv("MAX_DELIVERIES", "3"))
CLAIM_IDLE_MS = int(os.getenv("CLAIM_IDLE_MS", "30000"))
MAX_CSV_BYTES = int(os.getenv("MAX_CSV_BYTES", str(20 * 1024 * 1024)))
WORKER_HEARTBEAT_PREFIX = "pulse:workers:heartbeat:"
WORKER_HEARTBEAT_INTERVAL_SECONDS = 5
WORKER_HEARTBEAT_TTL_SECONDS = 20
WORKER_STOP_PREFIX = "pulse:workers:stop:"


def staging_path(relative_path: str) -> Path:
    """Resolve a staged path while preventing queue data from escaping staging."""
    candidate = (STAGING_ROOT / relative_path).resolve()
    if not candidate.is_relative_to(STAGING_ROOT):
        raise ValueError("Staged path is outside the configured staging directory")
    return candidate


def database_connection():
    import psycopg2

    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=5,
    )
