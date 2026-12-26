# PulseCommerce Engine

[Read the files in order](#file-order) · [Start the pipeline](#start-the-pipeline) · [Run tests](#tests)

PulseCommerce imports commerce orders into PostgreSQL. Ingestion saves the input on disk and registers a batch in PostgreSQL. Redis Streams distributes batch references to workers. Workers acknowledge each delivery after the database transaction commits. If a worker crashes, another can reclaim its pending entry. Repeated validation failures go to the dead-letter stream for review.

```text
CSV or API → staged file + PostgreSQL batch → Redis Streams
                                                   ↓
                                            worker pool
                                                   ↓
                                   PostgreSQL orders, items and metrics
```

## Start the pipeline

Install Docker Desktop and open PowerShell in the repository root. The first command creates a private `.env` with a random local database password if the file is missing. Keep the original password when reusing an existing PostgreSQL volume. Git ignores `.env`.

```powershell
if (-not (Test-Path -LiteralPath '.env')) {
    $password = [guid]::NewGuid().ToString('N')
    New-Item -ItemType File -Path '.env' -Value "DB_PASSWORD=$password" | Out-Null
}
docker compose --profile demo up -d --build --scale worker=1
docker compose --profile demo ps -a
```

For a fresh local demo only `DB_PASSWORD` is required in `.env`. The defaults use PostgreSQL on `localhost:5434` and Redis on `localhost:6380`. Override `PULSE_DB_PORT` or `PULSE_REDIS_PORT` if a host port is busy. [config.py](src/pulsecommerce/config.py) lists the remaining options. To connect your store, see [Import real orders](#import-real-orders).

The stack runs the schema initializer, worker, scheduler, Streamlit, Prometheus, and Grafana. Open Streamlit on localhost port 8502, Prometheus on 9091, and Grafana on 3001. Scale the existing worker service with `docker compose --profile demo up -d --scale worker=4 worker`.

## Use the dashboard

To run Streamlit locally with the dependencies installed, open PowerShell in the repository root and run this single command.

```powershell
streamlit run dashboard/app.py
```

The dashboard finds `src/` automatically. Its default local address is `http://localhost:8501`. The Compose dashboard uses port 8502. Live data requires Redis, PostgreSQL and an initialized schema.

### Host setup for pipeline commands

For a first-time host setup, install `requirements.txt` and start Redis and PostgreSQL with `docker compose up -d --wait`. In the terminal where you run `python -m pulsecommerce.*` commands, set `$env:PYTHONPATH = "$PWD\src"`. Run `python -m pulsecommerce.init_db` and then `python -m pulsecommerce.step_05_worker`. Rerun the schema initializer after updating an existing host deployment.

### Dashboard views

**Sales** is available from the top navigation. Pick the order source, currency, and date range to see order value, average order value, and the products with the highest item value. Download the current top-20 product report as CSV. WooCommerce and the historical Olist dataset stay separate, and sample carts and synthetic traffic are excluded. WooCommerce totals cover snapshots imported with processing or completed status. Olist totals cover delivered orders. Values are reported per currency and do not reconcile later refunds or status changes.

**Operations** opens by default. Check Redis queues, worker heartbeats and throughput, search batches by source, ID or worker, and filter by status. Expand the performance or batch trace sections for details. In **Controls**, import data, reconcile batches or replay a dead-letter entry. The host Python workflow also provides worker controls. In Compose, scale workers from PowerShell.

## Import real orders

Set `WC_STORE_URL` to the HTTPS base URL of a WooCommerce store you are authorized to access. Set `WC_CONSUMER_KEY` and `WC_CONSUMER_SECRET` in `.env` using a read-only key. After changing these settings, run `docker compose --profile demo up -d scheduler` to apply them. With these values configured, the scheduler imports WooCommerce order pages and scans the CSV inbox. Without WooCommerce configuration it still scans the inbox and reconciles stale batches.

Use the regular command for a checkpointed import or use explicit dates for a historical backfill. Explicit backfills leave the scheduler checkpoint unchanged.

```powershell
python -m pulsecommerce.step_02_ingest --woocommerce
python -m pulsecommerce.step_02_ingest --woocommerce --since 2026-12-01T00:00:00Z --until 2026-12-08T00:00:00Z
```

For the Compose workflow, run the same Python command in a one-off worker container with `docker compose --profile demo run --rm --no-deps worker`. The first checkpointed run looks back 24 hours by default. Each page is staged before publishing, and the checkpoint advances after all pages in the window are queued. The adapter imports new order snapshots and keeps the first committed version. Status changes, refunds and deletions after initial import require a change-sync workflow.

WooCommerce staging stores an allowlisted JSON projection. It excludes billing and shipping addresses, contact details, and arbitrary line-item metadata before writing to disk. Store URL and order ID together identify a WooCommerce order. Keep the configured store URL stable. Supply credentials through the environment and protect the data directory. A live test requires an authorized store and a valid read-only key.

## Data sources and operating behavior

| Source | What it supplies | How it enters |
| --- | --- | --- |
| WooCommerce REST API | Orders from an authorized store. Live credentials and import verification depend on the store. | Scheduled HTTPS pull or manual import. Each 100-order page is projected to allowlisted JSON. |
| DummyJSON carts API | Public simulated carts. | Explicit demo import or the scheduler's optional `--dummyjson` flag. |
| Kaggle `akshayshirol/e-commerce-customer-order-dataset` | `Ecommerce_2000.csv`. | Downloaded through KaggleHub, then read from the CSV inbox. |
| Local Olist dataset | Orders, customers, order items, products, and optional category translations in separate CSVs. | Explicit Olist import stages the originals and generates joined JSON for processing. |
| Built-in benchmark | Synthetic orders and malformed test input. | Generated locally. |

Redis Streams is the queue. Ingest publishes a batch reference with `XADD`. Workers pull via blocking `XREADGROUP`. An empty stream waits for up to two seconds per read without calling an external source API. The worker acknowledges after PostgreSQL commits. A lease lets another worker reclaim idle work. A PostgreSQL row lock serializes finalization of one batch, while unique keys enforce order and line-item deduplication. A Redis lock coordinates reconciliation runs.

WooCommerce polling uses the scheduler's normal interval after importing orders. Empty polls and failures increase the eligible delay up to ten minutes plus jitter by default. Server `Retry-After` can extend this delay. Authentication errors wait at least 15 minutes. CSV scanning and reconciliation share the same scheduler loop, so slow store requests can delay the next scan. This cooldown is held in the scheduler process. Manual imports are separate.

## How order totals are calculated

- **Kaggle CSV** uses `FinalAmount` and `DiscountAmount` from the export. `TotalAmount` is the amount before discount. For older files without `FinalAmount`, supply the net line value in `TotalAmount`. The importer counts identical rows once and keeps distinct lines for the same order. Include a distinct line identifier column if two otherwise identical rows represent separate purchases.
- **Olist** includes orders with at least one item. Each item contributes its price to product value and its freight to shipping. Order value includes both. The Sales report also excludes freight from product rankings for earlier imports.
- **DummyJSON** uses the discounted product amount when available. Demo carts and benchmark orders stay out of Sales.

PostgreSQL keeps the first committed order for each source and order ID. Reimporting a file does not replace previously stored totals. Validate corrected historical data in a separate database before planning a backfill.

## Sample data and failure recovery

- **CSV** — Run `python -m pulsecommerce.download_kaggle` to save `Ecommerce_2000.csv` in `data/inbox`, then run `python -m pulsecommerce.step_02_ingest`. You can pass an alternate path with `--csv`.
- **Olist** — Run `python -m pulsecommerce.step_02_ingest --olist` with the orders, customers, items, and products CSVs in `data`. The importer stages each original with a checksum, saves a manifest and joins the staged files.
- **DummyJSON** — Run `python -m pulsecommerce.step_02_ingest --dummyjson` for a sample cart batch.
- **Recovery** — Run `python -m pulsecommerce.step_07_reconcile` to republish stale unfinished batches with missing Redis entries. Run `python -m pulsecommerce.step_08_replay <dlq-entry-id>` to create a new batch from a dead-letter entry. For a corrected Kaggle input, add `--corrected-csv data/inbox/corrected.csv`.
- **Controlled failure** — The dashboard can queue malformed data or a synthetic burst. To demonstrate worker restart recovery, stop the regular demo workers, run a one-off worker with `python -m pulsecommerce.step_05_worker --worker-id demo-crash --exit-after-claim`, and queue a burst. Restart the regular workers and watch a pending entry get reclaimed after the lease expires.

Redis is configured with AOF and a one-second flush policy. Recovery relies on retaining PostgreSQL, the staged inputs, and the Redis volume. A regular restart can replay an entry. PostgreSQL keeps one order per source identity and one item per source line.

## Measure the flash-sale workload

Use the synthetic generator locally. Compare the synchronous baseline with one and four queue workers using the same settings. Run each configuration more than once before drawing throughput conclusions.

```powershell
python -m pulsecommerce.step_09_benchmark --mode direct --rate 500 --duration 60
python -m pulsecommerce.step_09_benchmark --mode queue --rate 500 --duration 60
python -m pulsecommerce.step_09_benchmark --mode queue --rate 10000 --duration 10 --batch-size 500 --producers 4
```

The producer limit bounds concurrent submissions. The benchmark separates the target, actual offered rate, accepted orders, and PostgreSQL commits. It also reports outstanding work and processing latency percentiles. In one ten-second local run with four producers, four worker processes, and 500-order batches, the 10,000-orders/sec target produced an actual offered rate of 4,048 orders/sec. PostgreSQL committed all 40,500 accepted orders at 2,184 orders/sec over the full run, including backlog drain. The backlog finished draining in approximately 8.25 seconds after acceptance ended. A separate local run prepared the same 3,000 orders in both configurations. Publishing and committing them took 3.92 seconds with one worker and 1.68 seconds with four worker processes.

## File order

Read **00–09** first. After that, use the other sections to explore one topic at a time. Each number opens a file. The numbers describe a reading order. Docker Compose starts services according to their dependencies.

### Trace one order

Start with [order A-10](tests/test_normalize.py#L71). Two units of audio equipment cost $40 before a 10% discount. A $5 cable brings the final total to **$41**. Find where the pipeline turns two CSV rows into a single order, then follow the commit and the Redis acknowledgement.

Keep track of three IDs. A **batch ID** identifies an import. A **stream entry ID** identifies a Redis message. A **source order ID** identifies a purchase within its source. Replaying the purchase can create a new batch and message while the original order remains in PostgreSQL.

| No. | File | Where to start |
| --- | --- | --- |
| 00 | [README.md](README.md) | Understand the flow, start the services and find the test commands. |
| 01 | [step_01_scheduler.py](src/pulsecommerce/step_01_scheduler.py) | Follow `scan_inbox` and the WooCommerce polling schedule. |
| 02 | [step_02_ingest.py](src/pulsecommerce/step_02_ingest.py) | Trace `ingest_csv` into `_stage_and_enqueue`. Find the PostgreSQL registration before the Redis publish. |
| 03 | [step_03_staging.py](src/pulsecommerce/step_03_staging.py) | Follow the temporary write, rename and checksum verification. |
| 04 | [step_04_streams.py](src/pulsecommerce/step_04_streams.py) | Inspect the five fields in `enqueue_batch`. The full payload stays on disk. |
| 05 | [step_05_worker.py](src/pulsecommerce/step_05_worker.py) | Start at `process_entry`. Follow the CSV branch to step 16 and the database call to step 06. |
| 06 | [step_06_database.py](src/pulsecommerce/step_06_database.py) | Find the transaction in `persist_batch`, then return to step 05 for `acknowledge`. |
| 07 | [step_07_reconcile.py](src/pulsecommerce/step_07_reconcile.py) | See how the scheduler republishes a registered batch when its Redis entry disappears. |
| 08 | [step_08_replay.py](src/pulsecommerce/step_08_replay.py) | Follow a dead-letter entry into a fresh batch and look for the corrected CSV option. |
| 09 | [step_09_benchmark.py](src/pulsecommerce/step_09_benchmark.py) | Compare orders offered, accepted and committed. Measure how long the queue takes to drain. |

### Walkthroughs and supporting code

| No. | File | What to study |
| --- | --- | --- |
| 10 | [01-scheduler.md](docs/01-scheduler.md) | Walk through step 01 and predict the next poll after a failed request. |
| 11 | [02-ingestion.md](docs/02-ingestion.md) | Walk through step 02 and compare the different sources. |
| 12 | [03-staging.md](docs/03-staging.md) | Walk through step 03 and [try the staging exercise](docs/03-staging.md#try-a-round-trip) without running Redis or PostgreSQL. |
| 13 | [config.py](src/pulsecommerce/config.py) | Find environment defaults, input limits, paths and database connections. |
| 14 | [`__init__.py`](src/pulsecommerce/__init__.py) | Identify the package imported as `pulsecommerce`. |
| 15 | [normalize.py](src/pulsecommerce/normalize.py) | Follow money parsing and conversion of a sample cart. |
| 16 | [csv_adapter.py](src/pulsecommerce/csv_adapter.py) | Trace both rows of A-10 through grouping, discounts and totals. |
| 17 | [download_kaggle.py](src/pulsecommerce/download_kaggle.py) | See how the downloader publishes a completed file to the inbox. |
| 18 | [olist_adapter.py](src/pulsecommerce/olist_adapter.py) | Trace the joins between orders, customers, products and freight. |
| 19 | [woocommerce.py](src/pulsecommerce/woocommerce.py) | Inspect pagination, field selection and store-specific order IDs. |
| 20 | [schema.sql](src/pulsecommerce/schema.sql) | Draw the links between batches, orders, items and metrics. Locate the unique keys. |
| 21 | [init_db.py](src/pulsecommerce/init_db.py) | See how the schema is applied before workers start. |

### Test files

| No. | File | What it checks |
| --- | --- | --- |
| 22 | [test_staging.py](tests/test_staging.py) | Saved bytes, changed content and paths outside the staging folder. |
| 23 | [test_source_preservation.py](tests/test_source_preservation.py) | Raw inputs, API pages, checkpoints and polling delays. |
| 24 | [test_normalize.py](tests/test_normalize.py) | Order A-10, item grouping, amounts and invalid inputs. |
| 25 | [test_worker.py](tests/test_worker.py) | Processing time and graceful shutdown. |
| 26 | [test_recovery_integration.py](tests/test_recovery_integration.py) | Crashes, missing acknowledgements and recovery with real PostgreSQL and Redis. |
| 27 | [test_metrics.py](tests/test_metrics.py) | The difference between a brief spike and a sustained backlog. |

### Monitoring and dashboard

| No. | File | What to follow |
| --- | --- | --- |
| 28 | [metrics.py](src/pulsecommerce/metrics.py) | Trace `pulse_queue_pending` from Redis to the metrics endpoint. |
| 29 | [prometheus.yml](ops/prometheus.yml) | Find the scrape interval and exporter address. |
| 30 | [prometheus-rules.yml](ops/prometheus-rules.yml) | Read the conditions that trigger alerts. |
| 31 | [pulse.yml](ops/grafana/datasources/pulse.yml) | See how Grafana connects to Prometheus. |
| 32 | [provider.yml](ops/grafana/dashboards/provider.yml) | Find the directory Grafana scans for dashboards. |
| 33 | [pulse.json](ops/grafana/dashboards/pulse.json) | Find the same pending metric in the first Grafana panel. |
| 34 | [app.py](dashboard/app.py) | Trace a queue count in Operations, an import in Controls and a Sales filter. |
| 35 | [style.css](dashboard/style.css) | Inspect the layout and status colors. |
| 36 | [config.toml](.streamlit/config.toml) | Find the Streamlit theme and local server settings. |

### Build and run

| No. | File | What to check |
| --- | --- | --- |
| 37 | [requirements.txt](requirements.txt) | Identify the Python dependencies. |
| 38 | [.gitignore](.gitignore) | Check which credentials, datasets and caches Git ignores. |
| 39 | [.dockerignore](.dockerignore) | Check what goes into the Docker build context. |
| 40 | [Dockerfile](Dockerfile) | Follow the Python image build and source copy. |
| 41 | [docker-compose.yml](docker-compose.yml) | Trace service dependencies, volumes, ports and worker scaling. |

[Back to setup](#start-the-pipeline) · [Run the tests](#tests) · [Measure throughput](#measure-the-flash-sale-workload)

Python pipeline modules are under `src/pulsecommerce`. WooCommerce field and pagination behavior follows the [Orders API](https://developer.woocommerce.com/docs/apis/rest-api/v3/orders/) and [authentication documentation](https://developer.woocommerce.com/docs/apis/rest-api/authentication/).

## Tests

Run the first suite with Python 3.11 or later and the packages from `requirements.txt`. Enable the second suite with a local test database and Redis instance available.

```powershell
$env:PYTHONPATH = "$PWD\src"
$env:PULSE_INTEGRATION = "0"
python -m unittest discover -s tests -v
$env:PULSE_INTEGRATION = "1"
python -m unittest discover -s tests -v
Remove-Item Env:PULSE_INTEGRATION
```

The integration tests use a temporary PostgreSQL schema and separate Redis keys. WooCommerce request tests use local response fixtures. The integration tests then exercise the WooCommerce order fields, commit and ack ordering, retries, and replay with real PostgreSQL and Redis.
