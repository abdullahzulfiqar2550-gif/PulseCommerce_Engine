# PulseCommerce Engine

PulseCommerce ingests commerce orders into PostgreSQL. It keeps the source input on disk before queueing work, uses Redis Streams to distribute work to a bounded worker pool, and acknowledges an entry after its database transaction commits. A crashed worker's pending entry can be reclaimed. Failed validation is retried and then written to the dead-letter stream.

```text
WooCommerce or CSV -> staged input + batch record -> Redis Streams
                                                          |
                                                 PostgreSQL worker
                                                          |
                                           orders, items, and metrics
```

## Start the pipeline

Install Docker Desktop. In PowerShell, create `.env` once from `.env.example` and set a local PostgreSQL password.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose --profile demo up -d --build --scale worker=1
```

The stack runs the schema initializer, worker, scheduler, Streamlit, Prometheus, and Grafana. Open Streamlit on localhost port 8502, Prometheus on 9091, and Grafana on 3001. Scale the existing worker service with `docker compose --profile demo up -d --scale worker=4 worker`.

For a host Python workflow, start Redis and PostgreSQL with `docker compose up -d --wait`, install `requirements.txt`, set `$env:PYTHONPATH = "$PWD\src"`, and run `python -m pulsecommerce.init_db`. Start `python -m pulsecommerce.step_05_worker` and optionally `python -m streamlit run dashboard/app.py` in separate terminals. Rerun the additive schema initializer after updating an existing host deployment.

## Import real orders

Set `WC_STORE_URL` to the HTTPS base URL of a WooCommerce store you are authorized to access. Set `WC_CONSUMER_KEY` and `WC_CONSUMER_SECRET` in `.env` using a read-only key. Restart the Compose scheduler after modifying its environment. With these values configured, the scheduler imports WooCommerce order pages and scans the CSV inbox. Without WooCommerce configuration it still scans the inbox and reconciles stale batches.

Use the regular command for a checkpointed import or use explicit dates for a historical backfill. Explicit backfills leave the scheduler checkpoint unchanged.

```powershell
python -m pulsecommerce.step_02_ingest --woocommerce
python -m pulsecommerce.step_02_ingest --woocommerce --since 2026-12-01T00:00:00Z --until 2026-12-08T00:00:00Z
```

For the Compose workflow, run the same Python command in a one-off worker container with `docker compose --profile demo run --rm --no-deps worker`. The first checkpointed run looks back 24 hours by default. Each page is staged before publishing, and the checkpoint advances after all pages in the window are queued. The adapter imports new order snapshots and keeps the first committed version. Status changes, refunds and deletions after initial import require a change-sync workflow.

WooCommerce staging stores an allowlisted JSON projection. It excludes billing and shipping addresses, contact details, and arbitrary line-item metadata before writing to disk. Store URL and order ID together identify a WooCommerce order. Keep the configured store URL stable. Supply credentials through the environment and protect the data directory. A live test requires an authorized store and a valid read-only key.

## Sample data and failure recovery

- **CSV** ? Run `python -m pulsecommerce.download_kaggle` to save the public `Ecommerce_2000.csv` in `data/inbox`, then run `python -m pulsecommerce.step_02_ingest`. You can pass an alternate path with `--csv`. The worker validates the staged bytes.
- **Olist** ? Run `python -m pulsecommerce.step_02_ingest --olist` with the orders, customers, items, and products CSVs in `data`. Original inputs are staged with checksums and an input manifest. The worker receives the staged joined records.
- **DummyJSON** ? Run `python -m pulsecommerce.step_02_ingest --dummyjson` for a sample cart batch. The dashboard's WooCommerce order values exclude these carts, offline datasets, and synthetic workload orders.
- **Recovery** ? Run `python -m pulsecommerce.step_07_reconcile` to republish stale unfinished batches with missing Redis entries. Run `python -m pulsecommerce.step_08_replay <dlq-entry-id>` to create a new batch from a dead-letter entry. For a corrected Kaggle input, add `--corrected-csv data/inbox/corrected.csv`.
- **Controlled failure** ? The dashboard can queue malformed data or a synthetic burst. To demonstrate worker restart recovery, stop the regular demo workers, run a one-off worker with `python -m pulsecommerce.step_05_worker --worker-id demo-crash --exit-after-claim`, and queue a burst. Restart the regular workers and watch a pending entry get reclaimed after the lease expires.

Redis is configured with AOF and a one-second flush policy. Recovery relies on retaining PostgreSQL, the staged inputs, and the Redis volume. A regular restart can replay an entry. PostgreSQL keeps one order per source identity and one item per source line.

## Measure the flash-sale workload

Use the synthetic generator locally. Compare the synchronous baseline with one and four queue workers using the same settings. Run each configuration more than once before drawing throughput conclusions.

```powershell
python -m pulsecommerce.step_09_benchmark --mode direct --rate 500 --duration 60
python -m pulsecommerce.step_09_benchmark --mode queue --rate 500 --duration 60
python -m pulsecommerce.step_09_benchmark --mode queue --rate 10000 --duration 10 --batch-size 500 --producers 4
```

The producer limit bounds concurrent submissions. The benchmark separates the target, actual offered rate, accepted orders, and PostgreSQL commits. It also reports outstanding work and processing latency percentiles. In one ten-second local run with four producers, four worker processes, and 500-order batches, the 10,000-orders/sec target produced an actual offered rate of 4,048 orders/sec. PostgreSQL committed all 40,500 accepted orders at 2,184 orders/sec over the full run, including backlog drain. The backlog finished draining in approximately 8.25 seconds after acceptance ended. A separate local run prepared the same 3,000 orders in both configurations. Publishing and committing them took 3.92 seconds with one worker and 1.68 seconds with four worker processes.

## Find the code

Read the numbered modules in order. Steps 01 through 06 cover scheduling, ingestion, staging, queuing, workers, and PostgreSQL. Steps 07 through 09 cover reconciliation, replay, and benchmarking. The numbering is a reading guide. Compose starts the services in dependency order.

| Responsibility | File |
| --- | --- |
| Read an API or file and publish staged work | `step_02_ingest.py`, `woocommerce.py`, `download_kaggle.py` |
| Map input to orders and line items | `woocommerce.py`, `csv_adapter.py`, `olist_adapter.py`, `normalize.py` |
| Store, process and recover work | `step_03_staging.py`, `step_04_streams.py`, `step_05_worker.py`, `step_06_database.py`, `schema.sql`, `step_07_reconcile.py`, `step_08_replay.py` |
| Schedule imports and generate test traffic | `step_01_scheduler.py`, `step_09_benchmark.py` |
| Observe and operate the pipeline | `dashboard/app.py`, `metrics.py`, `ops/`, `docker-compose.yml` |

Python pipeline modules are under `src/pulsecommerce`. WooCommerce field and pagination behavior follows the [Orders API](https://developer.woocommerce.com/docs/apis/rest-api/v3/orders/) and [authentication documentation](https://developer.woocommerce.com/docs/apis/rest-api/authentication/).

## Tests

```powershell
$env:PYTHONPATH = "$PWD\src"
python -m unittest discover -s tests -v
$env:PULSE_INTEGRATION = "1"
python -m unittest discover -s tests -v
```

The integration tests use a temporary PostgreSQL schema and separate Redis keys. WooCommerce request tests use local response fixtures. The integration tests then exercise the WooCommerce order fields, commit and ack ordering, retries, and replay with real PostgreSQL and Redis.
