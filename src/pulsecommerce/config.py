import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

STAGING_ROOT = (PROJECT_ROOT / os.getenv("STAGING_ROOT", "data/staging/raw")).resolve()
REDIS_HOST = os.getenv("PULSE_REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("PULSE_REDIS_PORT", "6380"))
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("PULSE_DB_PORT", "5434"))
DB_NAME = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "pulsecommerce_db"))
DB_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "pulse_admin"))
DB_PASSWORD = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", ""))
DUMMYJSON_URL = os.getenv("DUMMYJSON_URL", "https://dummyjson.com/carts")
WC_STORE_URL = os.getenv("WC_STORE_URL", "")
WC_CONSUMER_KEY = os.getenv("WC_CONSUMER_KEY", "")
WC_CONSUMER_SECRET = os.getenv("WC_CONSUMER_SECRET", "")
WC_BOOTSTRAP_HOURS = int(os.getenv("WC_BOOTSTRAP_HOURS", "24"))
MAX_API_BYTES = int(os.getenv("MAX_API_BYTES", str(10 * 1024 * 1024)))

STREAM_NAME = "pulse:orders:raw"
DLQ_STREAM_NAME = "pulse:orders:dlq"
CONSUMER_GROUP = "pulse-transformers"
MAX_DELIVERIES = int(os.getenv("MAX_DELIVERIES", "3"))
CLAIM_IDLE_MS = int(os.getenv("CLAIM_IDLE_MS", "30000"))
MAX_CSV_BYTES = int(os.getenv("MAX_CSV_BYTES", str(20 * 1024 * 1024)))
DB_INSERT_PAGE_SIZE = max(1, int(os.getenv("DB_INSERT_PAGE_SIZE", "500")))
WORKER_HEARTBEAT_PREFIX = "pulse:workers:heartbeat:"
WORKER_HEARTBEAT_INTERVAL_SECONDS = 5
WORKER_HEARTBEAT_TTL_SECONDS = 20
WORKER_STOP_PREFIX = "pulse:workers:stop:"


def staging_path(relative_path: str) -> Path:
    """Resolve a staged path while preventing queue data from escaping staging."""
    if "\\" in relative_path or Path(relative_path).is_absolute():
        raise ValueError("Staged path is outside the configured staging directory")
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
