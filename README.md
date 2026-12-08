# PulseCommerce Engine

PulseCommerce is a student project demonstrating recoverable asynchronous order ingestion. The implementation follows:

```text
DummyJSON carts / Kaggle CSV / joined Olist CSVs
        -> immutable raw staging
        -> Redis Streams consumer group
        -> bounded worker processes
        -> idempotent PostgreSQL persistence
```

The queue buffers bursts; it does not make PostgreSQL infinitely fast. The 10,000-orders/second figure is a synthetic benchmark target, not a measured result or a laptop throughput guarantee. Delivery is at-least-once, with database uniqueness constraints making replay safe.

## Architecture choices

- **Queue:** Redis Streams, explicit acknowledgements, pending-entry recovery, and a dead-letter stream.
- **Sources:** DummyJSON carts (no API key), the Kaggle order CSV, and the local Olist dataset. DummyJSON carts are sample cart data, not completed real-world sales.
- **Staging:** source bytes are written to a temporary file, flushed, and atomically renamed before a batch is queued.
- **Persistence:** PostgreSQL stores order headers and items separately; `(source, source_order_id)` and `(order_id, source_line_id)` enforce idempotency.
- **Scaling:** multiple worker processes share a Redis consumer group. This distributes processing work; it does not physically shard PostgreSQL.
- **Dashboard:** `dashboard/app.py` reads the Streams pipeline's PostgreSQL and Redis metrics, refreshes live data every five seconds, and shows orders, batch states, workers, and dead-letter entries.

No WooCommerce credentials, RabbitMQ, WebSocket bridge, or database-sharding setup is required for the initial implementation.

## Run locally (Windows / PowerShell)

Prerequisites: Python 3.11+, Docker Desktop running, and Git.

1. Create a local environment file if you do not already have one, then set a private password:

   ```powershell
   if (-not (Test-Path .env)) { Copy-Item .env.example .env }
   notepad .env
   ```

2. Start the storage services and install Python dependencies:

   ```powershell
   docker compose up -d
   python -m pip install -r requirements.txt
   ```

3. Initialize the additive database schema:

   ```powershell
   $env:PYTHONPATH = "$PWD\src"
   python -m pulsecommerce.init_db
   ```

4. Download the optional Kaggle CSV and enqueue it:

   ```powershell
   python -m pulsecommerce.download_kaggle
   python -m pulsecommerce.ingest
   ```

   KaggleHub reads the public dataset `akshayshirol/e-commerce-customer-order-dataset`, file `Ecommerce_2000.csv`, and saves it under `data\inbox`. If authentication is required, create a token at <https://www.kaggle.com/settings/api> and keep it outside the repository. KaggleHub can read it from `%USERPROFILE%\.kaggle\access_token` or the `KAGGLE_API_TOKEN` environment variable; never commit or share the token. The CSV is staged unchanged before the worker parses it.

   To ingest a DummyJSON batch instead:

   ```powershell
   python -m pulsecommerce.ingest --dummyjson
   ```

   To join and ingest the local Olist dataset:

   ```powershell
   python -m pulsecommerce.ingest --olist
   ```

   The Olist adapter joins `olist_orders_dataset.csv`, `olist_customers_dataset.csv`, `olist_order_items_dataset.csv`, `olist_products_dataset.csv`, and the optional category translation CSV from `data`. It creates one order with one or more items per Olist order, uses `BRL` currency, and stages the joined JSON payload before queue publication.

5. In separate PowerShell terminals, run one or more workers. Set `PYTHONPATH` in each terminal:

   ```powershell
   $env:PYTHONPATH = "$PWD\src"
   python -m pulsecommerce.worker --worker-id worker-1
   ```

   Use distinct consumer IDs such as `worker-2`, `worker-3`, and `worker-4` to scale the group. Workers acknowledge only after the PostgreSQL transaction commits. Idle pending messages are reclaimed after `CLAIM_IDLE_MS`; failures are retried and moved to `pulse:orders:dlq` after `MAX_DELIVERIES`.

6. Reconcile batches left pending if the ingestor stopped between staging and queue publication:

   ```powershell
   $env:PYTHONPATH = "$PWD\src"
   python -m pulsecommerce.reconcile
   ```

7. Start the live dashboard:

   ```powershell
   $env:PYTHONPATH = "$PWD\src"
   python -m streamlit run dashboard/app.py
   ```

   The dashboard refreshes every five seconds. Its sidebar shows the worker and ingestion commands; run workers in separate terminals. The optional CSV explorer previews local files but does not ingest them.

## Configuration and data safety

- `.env.example` contains local development settings. Keep `.env`, Kaggle credentials, and real commerce data out of Git.
- Compose binds Redis and PostgreSQL to localhost only, enables Redis AOF (`appendfsync everysec`), and gives the Streams pipeline a PostgreSQL volume separate from the earlier prototype. Host ports `6380` and `5434` let both stacks run without sharing database files.
- Staged files live under `data\staging\raw`; the folder is ignored by Git. Do not use private customer exports for demonstrations.
- CSV file size defaults to 20 MiB (`MAX_CSV_BYTES`). The CSV adapter validates the documented order columns and uses pseudonymous customer IDs. Currency defaults to USD because the selected dataset does not define a currency column.
- Local Olist CSV files are joined before staging. They are also ignored by Git and should not contain private or unapproved customer exports.
- Raw staging plus database idempotency and queue recovery provide recoverable at-least-once processing, not an absolute zero-data-loss or exactly-once guarantee.

## Development status

The first vertical slice now covers schema initialization, DummyJSON, Kaggle CSV, and local Olist CSV ingestion, immutable staging, Redis Streams, retry/DLQ handling, pending-batch reconciliation, idempotent order/item writes, and a live Streamlit dashboard. The Olist adapter processes 98,666 orders while preserving order-item relationships and pseudonymous customer references. Prometheus/Grafana metrics and controlled load/failure demonstrations remain follow-up milestones. Performance claims should only be reported after measured runs.

Focused local tests:

```powershell
$env:PYTHONPATH = "$PWD\src"
python -m unittest discover -s tests -v
```
