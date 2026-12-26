[File order](../README.md#file-order) / [01 Scheduler](01-scheduler.md) / [02 Ingestion](02-ingestion.md) / [03 Staging](03-staging.md)

# 02 · Ingestion — how does input become work?

Open [`step_02_ingest.py`](../src/pulsecommerce/step_02_ingest.py) alongside this lesson. The numbers match the source. Blank lines separate sections and are omitted.

**Ingestion** brings data into the system. All four input paths use `_stage_and_enqueue` to save bytes, register a batch and publish a message. The worker later checks the data, creates orders and commits them. Queuing is one milestone on that journey.

**First reading.** From the scheduler, jump to [CSV input](#csv-input) at line 107. When you reach line 126, come back to [the shared publishing function](#the-shared-publishing-function) at line 26. For a manual import, start at line 150.

## Libraries and local modules

| Line | Python | What it does and why |
| ---: | --- | --- |
| 1 | `import argparse` | Parse the flags used when someone runs this module directly. |
| 2 | `import hashlib` | Compute a digest of CSV bytes so a scheduled scan can recognize previously registered input. |
| 3 | `import json` | Read demo JSON and encode the Olist file inventory as JSON. |
| 4 | `import logging` | Report the result of publishing each batch. |
| 5 | `from datetime import datetime, timedelta, timezone` | Import timestamps, time differences and UTC for precise import windows. |
| 6 | `from pathlib import Path` | Represent paths as objects that can resolve directories, inspect extensions and open files. |
| 8 | `import requests` | Use the Requests library for the public demo API. |
| 10 | `from pulsecommerce import step_03_staging as staging` | Give the staging module a short local name. Calls like `staging.stage_payload` identify where the disk operation lives. |
| 11 | `from pulsecommerce.config import (` | Start a grouped import of settings so multiple lines can form one statement. |
| 12 | `DUMMYJSON_URL, MAX_API_BYTES, MAX_CSV_BYTES, PROJECT_ROOT,` | Get the demo URL, the WooCommerce page size limit in bytes, the CSV size limit and the project folder. |
| 13 | `WC_BOOTSTRAP_HOURS, WC_CONSUMER_KEY, WC_CONSUMER_SECRET, WC_STORE_URL,` | Get the initial lookback in hours, the two credential settings and the store URL. Values come through configuration. |
| 14 | `)` | Close the settings import. No network request has been made. |
| 15 | `from pulsecommerce.step_06_database import (` | Start importing the database operations needed during intake. |
| 16 | `batch_exists, load_ingestion_checkpoint, mark_batch_queued, register_batch, save_ingestion_checkpoint,` | Check for known input, read a checkpoint, record a queue ID, register a batch and save a checkpoint. The database module owns the SQL. |
| 17 | `)` | Complete the database import so the functions are available by name. |
| 18 | `from pulsecommerce.step_04_streams import enqueue_batch, ensure_consumer_group, redis_client` | Bring in the Redis publisher, the worker-group initializer and the client factory. |
| 19 | `from pulsecommerce.olist_adapter import OLIST_FILES, OLIST_TRANSLATION, build_olist_payload` | Bring in the required Olist filenames, optional translation filename and the function that joins the data. |
| 20 | `from pulsecommerce.woocommerce import fetch_order_pages, validate_endpoint` | Let the WooCommerce adapter check the URL and yield filtered pages one at a time. |
| 22 | `logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")` | Request logs at INFO level or higher with time, severity and message. If logging already has handlers, this call normally leaves them in place. |
| 23 | `LOGGER = logging.getLogger("pulsecommerce.step_02_ingest")` | Get a stable logger name for this component even when it is launched as a program. |

## The shared publishing function

A **batch** is one trackable delivery of data. A batch may contain many orders. The database identifies it by `batch_id`, the staged file stores its bytes, and a Redis message tells a worker that work is ready.

| Line | Python | What it does and why |
| ---: | --- | --- |
| 26 | `def _stage_and_enqueue(` | Define the common helper. The leading underscore signals an internal convention. Python still permits other modules such as replay to call it. |
| 27 | `source: str,` | Accept a source label such as `"kaggle_csv"`. The worker will use it to select a converter. |
| 28 | `source_ref: str,` | Accept the input's origin, such as a path, endpoint or saved file inventory. This helps trace the batch later. |
| 29 | `raw_payload: bytes,` | Accept bytes so staging can preserve the supplied representation without another text conversion. |
| 30 | `suffix: str,` | Accept a file extension to distinguish JSON from CSV in storage. |
| 31 | `row_count_hint: int \| None,` | Allow an estimated count or `None` for unknown. This avoids parsing a whole CSV merely to label the message. |
| 32 | `) -> str:` | Finish the function header. `-> str` documents that the caller receives a batch ID string. |
| 33 | `batch_id, checksum = staging.stage_payload(raw_payload, suffix=suffix)` | Call [step 03](03-staging.md). Save the bytes first and unpack the two returned values into a new ID and a checksum. |
| 34 | `staged_path = batch_id + suffix` | Rebuild the relative filename using the same ID and extension as staging. Each service can resolve it against its own shared folder mount. |
| 35 | `register_batch(` | Begin the database insert. A registered batch can be found by recovery if publishing later fails. |
| 36 | `batch_id=batch_id,` | Pass the generated ID. On the left is the function parameter name, on the right is this function's local variable. |
| 37 | `source=source,` | Save which converter should handle the data. |
| 38 | `source_ref=source_ref,` | Save the input's original reference to support tracing and duplicate checks. |
| 39 | `staged_path=staged_path,` | Save the relative location of the preserved bytes. |
| 40 | `checksum=checksum,` | Save the checksum so a later worker can compare the file with what was registered. |
| 41 | `row_count_hint=row_count_hint,` | Save the optional count. A missing estimate stays unknown in PostgreSQL. |
| 42 | `)` | Complete registration. A newly inserted batch starts as `pending` according to [schema.sql](../src/pulsecommerce/schema.sql#L8). |
| 44 | `with redis_client() as client:` | Open a Redis client in a `with` block. Python runs the client's cleanup when the block ends, even on an exception. |
| 45 | `ensure_consumer_group(client)` | Make sure the stream has a consumer group, which coordinates delivery among workers. |
| 46 | `entry_id = enqueue_batch(client, batch_id, source, staged_path, checksum, row_count_hint)` | Append a small message with identifiers and metadata. Redis returns an entry ID for this publication. The file contents stay on disk. |
| 47 | `mark_batch_queued(batch_id, entry_id)` | Link the stream entry to the registered batch. [The SQL](../src/pulsecommerce/step_06_database.py#L182) changes `pending` to `queued` without reversing a faster worker's progress. |
| 48 | `LOGGER.info(` | Start one log entry for a successful handoff. |
| 49 | `"Staged and queued %s batch %s (%s rows; stream entry %s)",` | Supply a template. The four `%s` placeholders receive the next four arguments in order. |
| 50 | `source,` | First placeholder identifies the source. |
| 51 | `batch_id,` | Second placeholder identifies the batch in PostgreSQL. |
| 52 | `row_count_hint if row_count_hint is not None else "unknown",` | Third displays the count or `"unknown"`. The explicit `is not None` check preserves a real count of zero. |
| 53 | `entry_id,` | Fourth identifies this Redis entry. It can help locate the message during troubleshooting. |
| 54 | `)` | Finish the log call after supplying all four values. |
| 55 | `return batch_id` | Return the batch ID so a caller can track the work even if a future recovery gives it another Redis entry ID. |

**What if Redis is unavailable at line 44?** The staged file and a pending database row already exist. [Reconciliation](../src/pulsecommerce/step_07_reconcile.py#L29) can republish a stale unfinished batch. If registration itself fails before the row exists, a file alone is invisible to that database scan. The filesystem write, database insert and Redis publication are separate operations.

## Demo carts

| Line | Python | What it does and why |
| ---: | --- | --- |
| 58 | `def ingest_dummyjson() -> str:` | Define a no-argument function returning a single batch ID. The scheduler can put this function in its list of jobs. |
| 59 | `response = requests.get(DUMMYJSON_URL, params={"limit": 30}, timeout=(3, 15))` | Request up to 30 sample carts. The timeout tuple gives 3 seconds to connect and a 15-second read timeout between incoming chunks. The full transfer can take longer. |
| 60 | `response.raise_for_status()` | Raise an exception for an HTTP error response before treating its contents as cart data. |
| 61 | `raw_payload = response.content` | Keep the response bytes. Any lightweight inspection below leaves those bytes unchanged. |
| 62 | `try:` | Try to get a useful count for the log and batch record. |
| 63 | `payload = json.loads(raw_payload)` | Decode the response into Python values using the JSON parser. |
| 64 | `except (UnicodeDecodeError, json.JSONDecodeError):` | Catch problems with the byte encoding or JSON syntax. |
| 65 | `row_count_hint = None` | Record that the count is unknown. This demo path can still preserve malformed input for worker validation. |
| 66 | `else:` | Run this branch only if parsing succeeded. |
| 67 | `carts = payload.get("carts") if isinstance(payload, dict) else None` | Read `carts` only from a dictionary, since other JSON values do not have dictionary keys. |
| 68 | `row_count_hint = len(carts) if isinstance(carts, list) else None` | Count the carts only if they are a list. An empty list has a known count of zero. |
| 70 | `return _stage_and_enqueue(` | Start the shared function call and return its result to the caller. |
| 71 | `"dummyjson",` | Mark the source as demo carts so the worker selects the right converter. |
| 72 | `DUMMYJSON_URL,` | Identify the configured API URL as the origin. |
| 73 | `raw_payload,` | Pass through the response bytes preserved at line 61. |
| 74 | `".json",` | Request a JSON filename. |
| 75 | `row_count_hint,` | Supply the count if it was possible to calculate one. |
| 76 | `)` | Finish the call. The result is the new batch ID. |

## WooCommerce pages and checkpoints

A **checkpoint** is the time boundary reached by a successful scheduled import. A **backfill** requests a particular historical window. The checkpoint records intake progress. Workers can still be processing the pages.

| Line | Python | What it does and why |
| ---: | --- | --- |
| 79 | `def ingest_woocommerce(since: datetime \| None = None, until: datetime \| None = None) -> list[str]:` | Accept optional start and end times. Return a list of batch IDs because the store may send several pages, or none. |
| 80 | `endpoint = validate_endpoint(WC_STORE_URL)` | Validate the configured base URL and construct the orders endpoint. The endpoint also identifies the store's checkpoint. |
| 81 | `end = until or datetime.now(timezone.utc).replace(microsecond=0)` | Use the supplied end time or capture the current UTC time at whole-second precision. One fixed end keeps the window stable while pages arrive. |
| 82 | `previous = load_ingestion_checkpoint(endpoint) if since is None else None` | Load the previous checkpoint only for a run without an explicit start. A backfill supplies its own boundary. |
| 83 | `# Overlap one second because publication timestamps have second-level precision.` | Explain the one-second overlap. Orders on a whole-second boundary could otherwise be missed. |
| 84 | `start = since or (` | Use an explicit start if supplied. The parentheses allow the fallback expression to continue on the next line. |
| 85 | `previous - timedelta(seconds=1) if previous else end - timedelta(hours=WC_BOOTSTRAP_HOURS)` | Otherwise start one second before the checkpoint. On the first run, look back the configured number of hours from the end, 24 by default. |
| 86 | `)` | Finish computing the start. A repeated order at the boundary is handled later by the database's unique order identity. |
| 87 | `batch_ids = []` | Collect batch IDs in an initially empty list. A successful empty window can leave this empty. |
| 88 | `for payload, rows in fetch_order_pages(` | Iterate over pairs from the adapter. Each pair contains the permitted fields encoded as JSON bytes and that page's order count. |
| 89 | `endpoint, WC_CONSUMER_KEY, WC_CONSUMER_SECRET, start, end, MAX_API_BYTES` | Supply the endpoint, credentials, fixed time window and response byte limit to the adapter. |
| 90 | `):` | Finish the loop header. Each yielded page runs the indented line once. |
| 91 | `batch_ids.append(_stage_and_enqueue("woocommerce", endpoint, payload, ".json", rows))` | Save and publish one page, then append its returned batch ID. An exception here or while fetching a later page stops execution before line 93. |
| 92 | `if since is None:` | Check again whether this is a regular checkpointed run. An explicit start preserves the regular import position. |
| 93 | `save_ingestion_checkpoint(endpoint, end)` | Record the completed window boundary after the page loop finishes, even for a successful empty window. Previously queued pages may still await a worker. |
| 94 | `return batch_ids` | Return the IDs. The scheduler uses an empty list as a signal to wait longer. |

**Example.** If the last checkpoint was noon UTC, the next scheduled run starts at 11:59:59 UTC. If page one is queued and page two fails, the checkpoint stays at noon. Page one may therefore appear in a later batch. The [unique source and order ID](../src/pulsecommerce/schema.sql#L40) protects stored orders from duplicate inserts.

## Time arguments

| Line | Python | What it does and why |
| ---: | --- | --- |
| 97 | `def _utc_argument(value: str) -> datetime:` | Define a conversion function that the command-line parser can call on a string. |
| 98 | `try:` | Begin a protected parse so invalid text gets a useful command-line error. |
| 99 | `timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))` | Replace the UTC marker `Z` with the equivalent `+00:00` offset and parse ISO-formatted text. |
| 100 | `except ValueError as error:` | Keep the original parsing error for context. |
| 101 | `raise argparse.ArgumentTypeError("Use an ISO 8601 timestamp with a UTC offset") from error` | Convert that error into an argument error and explain the expected format. `from error` links the two exceptions. |
| 102 | `if timestamp.tzinfo is None:` | Reject timestamps with no time zone. The same clock reading can mean different instants in different places. |
| 103 | `raise argparse.ArgumentTypeError("The timestamp must include a UTC offset")` | Tell the caller which detail is missing. |
| 104 | `return timestamp.astimezone(timezone.utc)` | Convert the instant to UTC. For example, `2026-12-08T15:00:00+05:00` becomes `2026-12-08T10:00:00Z`. |

## CSV input

The scheduler calls this function with `skip_seen=True`. The command-line CSV branch uses its default of `False`. This difference explains why the same file can be skipped during an inbox scan and accepted during a manual import.

| Line | Python | What it does and why |
| ---: | --- | --- |
| 107 | `def ingest_csv(` | Start the CSV function used by the scheduler, manual imports and corrected CSV replays. |
| 108 | `csv_path: Path, source_ref: str \| None = None, *, skip_seen: bool = False,` | Accept a path and optional reference. The `*` makes `skip_seen` a keyword-only option, so the caller must name it to enable it. |
| 109 | `) -> str \| None:` | Document the two results. A new import returns a string ID. A skipped file returns `None`. |
| 110 | `resolved_path = csv_path.expanduser().resolve()` | Expand a user's home-directory shorthand and resolve the path to an absolute location for consistent comparison. |
| 111 | `if resolved_path.suffix.lower() != ".csv":` | Lowercase the last extension before checking it, so the importer itself accepts `.CSV` as well as `.csv`. |
| 112 | `raise ValueError("The Kaggle input must be a .csv file")` | Report an unexpected extension early. A valid extension alone says nothing about the columns inside. |
| 113 | `if not resolved_path.is_file():` | Verify that the resolved location points to a file. A directory named `orders.csv` would fail this check. |
| 114 | `raise FileNotFoundError("CSV file not found: " + str(resolved_path))` | Include the resolved location in the error so the operator knows where the importer looked. |
| 115 | `with resolved_path.open("rb") as csv_file:` | Open the file in binary read mode. `with` closes it when the block ends. |
| 116 | `raw_payload = csv_file.read(MAX_CSV_BYTES + 1)` | Read at most the byte limit plus one. A single extra byte distinguishes an exactly full file from an oversized one without loading an arbitrarily large file. |
| 117 | `if len(raw_payload) > MAX_CSV_BYTES:` | Compare the bytes actually read with the configured maximum. Equality is accepted. |
| 118 | `raise ValueError(` | Start building a clear error if the extra byte was present. |
| 119 | `"CSV exceeds the configured size limit of "` | Explain the reason for rejecting this input. |
| 120 | `+ str(MAX_CSV_BYTES)` | Convert the configured number to text so the message reflects the actual limit. |
| 121 | `+ " bytes"` | Specify bytes as the unit. |
| 122 | `)` | Finish raising the error. No staged file or queue entry has been created on this path. |
| 123 | `reference = source_ref or str(resolved_path)` | Use a supplied nonempty reference, for example a replay ID, or the resolved file location. |
| 124 | `if skip_seen and batch_exists("kaggle_csv", reference, hashlib.sha256(raw_payload).hexdigest()):` | Only when skipping is enabled, compute the content checksum and ask PostgreSQL whether the source, reference and checksum have already been registered. This lookup considers all batch statuses. |
| 125 | `return None` | Stop before staging another copy of a known input. A previously failed batch may still require recovery. |
| 126 | `return _stage_and_enqueue("kaggle_csv", reference, raw_payload, ".csv", None)` | Otherwise hand the bytes to line 26. Use the CSV source label and extension and leave the count unknown until the contents are interpreted. |

**Two checks answer different questions.** At line 124, moving an unchanged file to another path can create another batch because the reference changed. At the database insert, [the source and order ID](../src/pulsecommerce/step_06_database.py#L118) still identify the same purchase. The first committed order is retained.

## Olist input

Olist stores related data in several CSVs. A **manifest** is a saved inventory that connects each original filename to the staged copy and its checksum. This makes it possible to trace a joined record back to the input files.

| Line | Python | What it does and why |
| ---: | --- | --- |
| 129 | `def ingest_olist(data_dir: Path) -> str:` | Define a directory-based import. It produces one batch ID for the joined output. |
| 130 | `resolved_dir = data_dir.expanduser().resolve()` | Resolve the input directory so subsequent file lookups share one base path. |
| 131 | `names = list(OLIST_FILES.values())` | Copy the four required filenames into a list so appending an optional file leaves the shared configuration unchanged. |
| 132 | `if (resolved_dir / OLIST_TRANSLATION).is_file():` | Check whether a product category translation file is available. |
| 133 | `names.append(OLIST_TRANSLATION)` | Include the translation file when present. Imports can proceed without it. |
| 134 | `manifest = {}` | Create an empty dictionary to hold the inventory. |
| 135 | `for name in names:` | Process one original filename at a time. |
| 136 | `source_id, checksum = staging.stage_payload((resolved_dir / name).read_bytes(), suffix=".csv")` | Read each original as bytes and stage it separately. Keep its ID and checksum. This path reads the entire file and does not use the CSV size check at line 116. |
| 137 | `manifest[name] = {"staged_path": source_id + ".csv", "sha256": checksum}` | Map the original name to its staged CSV filename and checksum. |
| 138 | `manifest_id, _ = staging.stage_payload(json.dumps(manifest).encode("utf-8"))` | Serialize the inventory to text, encode it as UTF-8 bytes and stage it with the default JSON extension. Keep its ID. The underscore convention means this caller ignores the second return value. |
| 139 | `# Join the preserved files directly instead of making a second temporary copy.` | Explain why the join reads the preserved snapshots directly. This avoids copying those snapshots into another folder. |
| 140 | `raw_payload, order_count = build_olist_payload(staging.STAGING_ROOT, manifest)` | Ask the adapter to join the staged files. It returns JSON bytes and a count of distinct orders with items. |
| 141 | `return _stage_and_enqueue(` | Send the joined result through the same publishing function the other sources use. |
| 142 | `"olist",` | Label the batch for the Olist converter. |
| 143 | `"olist_manifest:" + manifest_id + ".json",` | Store a reference to the JSON inventory so the original source files can be traced later. |
| 144 | `raw_payload,` | Pass the derived JSON bytes containing the joined information. |
| 145 | `".json",` | Select the JSON extension for the joined file. |
| 146 | `order_count,` | Supply the adapter's order count. One order may have several item rows. |
| 147 | `)` | Complete the call and return the joined batch ID. The individual source copies and inventory have their own file IDs. |

## Choose a source at the command line

| Line | Python | What it does and why |
| ---: | --- | --- |
| 150 | `if __name__ == "__main__":` | Run the parser only when this file is the entry point. The scheduler can import the functions above without triggering a manual import. |
| 151 | `parser = argparse.ArgumentParser(description="Stage and queue one source batch.")` | Create a parser with a brief description of the command. |
| 152 | `source_group = parser.add_mutually_exclusive_group()` | Make the source options mutually exclusive. At most one can be explicit, and zero selects the CSV fallback. |
| 153 | `source_group.add_argument(` | Begin defining the CSV argument in the source group. |
| 154 | `"--csv",` | Name the option `--csv`. |
| 155 | `type=Path,` | Ask the parser to turn the supplied text into a `Path` before it calls the importer. |
| 156 | `default=PROJECT_ROOT / "data" / "inbox" / "Ecommerce_2000.csv",` | Set the default inbox filename for a manual invocation without a source option. The scheduler separately scans all matching files. |
| 157 | `help="Kaggle order CSV with the documented order columns",` | Explain which kind of CSV the operator must supply. |
| 158 | `)` | Complete the CSV option definition. |
| 159 | `source_group.add_argument(` | Start the demo cart option in the same group. |
| 160 | `"--dummyjson",` | Name it `--dummyjson`. |
| 161 | `action="store_true",` | Use a switch that becomes true when present. It takes no following value. |
| 162 | `help="Fetch a cart batch from the public DummyJSON API",` | Describe the public source in the command's help output. |
| 163 | `)` | Complete the demo option definition. |
| 164 | `source_group.add_argument(` | Start the Olist switch in the same group. |
| 165 | `"--olist",` | Name it `--olist`. |
| 166 | `action="store_true",` | Store a Boolean so the dispatch code can select this branch. |
| 167 | `help="Join the local Olist orders, customers, items, and products CSVs",` | Explain which related tables will be joined. |
| 168 | `)` | Complete the Olist option definition. |
| 169 | `source_group.add_argument("--woocommerce", action="store_true", help="Import real orders using WooCommerce REST API")` | Add the WooCommerce switch and its help text in one statement. The group prevents combining it with the other sources. |
| 170 | `parser.add_argument("--since", type=_utc_argument, help="Optional WooCommerce backfill start time")` | Add an optional start outside the source group so it can accompany WooCommerce. Use the UTC converter at line 97. |
| 171 | `parser.add_argument("--until", type=_utc_argument, help="Optional WooCommerce backfill end time")` | Add an optional end with the same conversion. |
| 172 | `args = parser.parse_args()` | Read the arguments and run the converters before making any import calls. |
| 173 | `if (args.since or args.until) and not args.woocommerce:` | Check whether either time was supplied without selecting WooCommerce. |
| 174 | `parser.error("--since and --until require --woocommerce")` | Stop with a usage error to prevent a date range from being silently ignored on another source. |
| 175 | `if args.until and not args.since:` | Check for an end without a start. The command allows a start alone, in which case line 81 supplies the end. |
| 176 | `parser.error("--until requires --since")` | Show the missing requirement and exit before calling an importer. |
| 177 | `if args.woocommerce:` | Give the WooCommerce flag its own branch. |
| 178 | `ingest_woocommerce(args.since, args.until)` | Pass the parsed dates, which can both be `None` for a regular checkpointed run. |
| 179 | `elif args.dummyjson:` | Otherwise check the demo flag. |
| 180 | `ingest_dummyjson()` | Request and queue demo carts. |
| 181 | `elif args.olist:` | Otherwise check the Olist flag. |
| 182 | `ingest_olist(PROJECT_ROOT / "data")` | Import the related files from the project's `data` directory. |
| 183 | `else:` | Fall back to the CSV branch when no earlier condition matched. |
| 184 | `ingest_csv(args.csv)` | Import the selected or default CSV. The manual call leaves `skip_seen` at its default of false. |

## Check your understanding

**Does `--since` change the scheduled checkpoint?** No. Lines 82 and 92 bypass both loading and saving the regular checkpoint for an explicit start. The [page failure test](../tests/test_source_preservation.py#L122) demonstrates another reason a checkpoint can stay unchanged.

**How can you inspect the options without importing anything?** From the project root with the Python dependencies available, run the following in PowerShell.

```powershell
$env:PYTHONPATH = "$PWD\src"
python -m pulsecommerce.step_02_ingest --help
```

Continue with **[03 Staging](03-staging.md)** to see what happens inside line 33.
