[File order](../README.md#file-order) / [01 Scheduler](01-scheduler.md) / [02 Ingestion](02-ingestion.md) / [03 Staging](03-staging.md)

# 01 · Scheduler — when should we look for work?

Open [`step_01_scheduler.py`](../src/pulsecommerce/step_01_scheduler.py) alongside this lesson. The numbers match the source. Blank lines separate sections and are omitted.

The scheduler repeats three jobs by default when a store is configured. It scans for CSVs, looks for unfinished batches that need recovery, then checks whether it is time to contact the store. The optional DummyJSON job adds sample carts. With no store URL the scan and recovery jobs still run.

**First reading.** For a single file such as `orders.csv`, start at line 59, jump from 73 to 16, then follow line 19 into [ingest_csv](02-ingestion.md#csv-input). Come back to the store logic once the CSV path makes sense.

## Imports and logging

| Line | Python | What it does and why |
| ---: | --- | --- |
| 1 | `"""Run scheduled API ingestion, CSV inbox scanning and batch reconciliation."""` | The module docstring describes the three responsibilities. Line 60 reuses it as command help. |
| 3 | `import argparse` | Load Python's command-line parser so the operator can change settings at launch. |
| 4 | `import logging` | Load logging so the scheduler can report errors with context and severity. |
| 5 | `from random import uniform` | Import a function that draws a random number from a range. Line 54 uses it to vary retry times. |
| 6 | `import time` | Supply an elapsed-time clock for deadlines and a sleep function for the main loop. |
| 8 | `from pulsecommerce.config import PROJECT_ROOT, WC_STORE_URL` | Get the project directory for finding files and the URL setting for enabling store polling. |
| 9 | `from pulsecommerce.step_02_ingest import ingest_csv, ingest_dummyjson, ingest_woocommerce` | Import the three entry points the scheduler can call. Importing the module defines its functions without running its command-line block. |
| 10 | `from pulsecommerce.step_07_reconcile import reconcile_pending_batches` | Import the recovery job. A batch may already exist in PostgreSQL even if publication to Redis failed. |
| 11 | `from pulsecommerce.woocommerce import WooCommerceHTTPError` | Import the specific exception that carries an HTTP status and a suggested retry delay. |
| 13 | `LOGGER = logging.getLogger(__name__)` | Create a logger named after the current module. `__name__` is the module name on import and `"__main__"` when run as the entry point. |

## Scan the inbox

| Line | Python | What it does and why |
| ---: | --- | --- |
| 16 | `def scan_inbox() -> None:` | Define a reusable function. `-> None` tells readers the useful result is its actions, such as starting imports. |
| 17 | `for path in sorted((PROJECT_ROOT / "data" / "inbox").glob("*.csv")):` | Join directory names with `Path`'s `/` operator. `glob` finds matching names directly in the inbox and `sorted` gives a predictable order. |
| 18 | `try:` | Start a separate error boundary for each path. Its position inside the loop matters. |
| 19 | `ingest_csv(path, skip_seen=True)` | Give the path to step 02. `skip_seen=True` asks it to check the source, resolved path and content checksum against previous registrations. |
| 20 | `except Exception:` | Catch ordinary exceptions from this file. The loop can still move to the next file. |
| 21 | `LOGGER.exception("Could not ingest inbox file %s", path.name)` | Record the filename and traceback so an operator can diagnose the problem. The file stays available for another scan. |

**Try predicting the next scan.** The first file is missing when the scheduler opens it. The second is valid. Because line 18 is inside the loop, line 21 reports the first failure and line 19 still runs for the second file.

## Give WooCommerce its own clock

A **poll** asks the store for new orders. **Backoff** means waiting longer after an empty result or failure. The object remembers the wait across loop iterations, in memory, for as long as this process lives.

| Line | Python | What it does and why |
| ---: | --- | --- |
| 24 | `class WooCommercePoll:` | Define a class so each polling instance can remember its own timing state. |
| 25 | `"""Back off the store independently of CSV intake and queue recovery."""` | Document why this state belongs to the store. The other jobs keep their normal loop schedule. |
| 27 | `def __init__(self, interval: int):` | Initialize a new instance. `self` is the instance being configured and `interval` is the normal wait in seconds. |
| 28 | `self.interval = interval` | Retain the original interval so a successful poll can restore it. |
| 29 | `self.delay = interval` | Set the changeable delay to the original interval. An empty result can double this value without losing the baseline. |
| 30 | `self.next_poll = 0.0` | Initialize the next deadline to zero so the first check is eligible immediately on the usual runtime clock. |
| 32 | `def run_if_due(self) -> None:` | Define one check per scheduler pass. The method handles its own timing. |
| 33 | `if time.monotonic() < self.next_poll:` | Compare the elapsed-time clock with the deadline. A manual change to the calendar clock should not change the wait. |
| 34 | `return` | Leave the method early when the deadline is still ahead. No store request or extra sleep occurs. |
| 36 | `retry_after = 0.0` | Start this attempt with no server-requested wait. A previous response should not set the minimum forever. |
| 37 | `try:` | Begin the protected store request. Network and API errors should leave the loop able to continue. |
| 38 | `batch_ids = ingest_woocommerce()` | Ask step 02 to import pages. It returns one batch ID per successfully queued page. |
| 39 | `except WooCommerceHTTPError as error:` | Handle a known HTTP failure first so its retry information is available as `error`. |
| 40 | `retry_after = error.retry_after_seconds` | Read the server's suggested delay converted to seconds by the WooCommerce adapter. |
| 41 | `if error.status in (401, 403):` | Check for missing or invalid authentication (401) or refused access (403). |
| 42 | `retry_after = max(retry_after, 900)` | Impose a minimum of 900 seconds, or 15 minutes. A longer server delay still wins. |
| 43 | `LOGGER.warning("%s", error)` | Report the HTTP error as a warning. Its message identifies the status. |
| 44 | `batch_ids = []` | Use an empty list to select the slower retry path below. A previous page may already have been queued before the failure. |
| 45 | `except Exception:` | Handle other ordinary failures such as a timeout or unexpected response format. |
| 46 | `LOGGER.exception("WooCommerce poll failed")` | Include a traceback to diagnose the unexpected failure. |
| 47 | `batch_ids = []` | Use the same retry timing as an empty result so the scheduler avoids a rapid retry loop. |
| 49 | `if batch_ids:` | A nonempty list is true in Python. At least one batch ID means this poll returned work. |
| 50 | `self.delay = self.interval` | Reset the growing delay to the original interval after finding work. |
| 51 | `wait = self.delay` | Use that normal delay directly for the next deadline. |
| 52 | `else:` | Handle either a successful empty result or a failed poll. |
| 53 | `self.delay = min(self.delay * 2, max(self.interval, 600))` | Double the delay. Cap the base at 600 seconds for normal settings, or at the interval itself if it is longer than 600 seconds. |
| 54 | `wait = max(retry_after, self.delay + uniform(0, self.delay * 0.2))` | Add random time from zero through 20% of the base delay. This is called jitter. Take the longer of that result and the server minimum, so the final wait can exceed the base cap. |
| 55 | `LOGGER.info("Next WooCommerce poll is eligible in %.0f seconds", wait)` | Log the wait rounded for display. The precise wait is still used on the next line. |
| 56 | `self.next_poll = time.monotonic() + wait` | Measure from the end of this poll and store its earliest next time. The main loop checks that deadline only once per pass. |

**Work through the numbers.** Assume the default interval of 60 seconds. An empty poll ending at clock reading 1,000 doubles the base to 120. With 12 seconds of jitter the deadline is 1,132. Checks at 1,060 and 1,120 return immediately. A check at 1,180 can call the store. A successful import then restores the base delay to 60 seconds. A server request to wait 1,800 seconds would override the 132-second wait.

## Start the loop

| Line | Python | What it does and why |
| ---: | --- | --- |
| 59 | `if __name__ == "__main__":` | Run this block only when Python launches the module as the program. Tests can import it without starting an endless loop. |
| 60 | `parser = argparse.ArgumentParser(description=__doc__)` | Build the parser. `__doc__` holds the text from line 1, which becomes the help description. |
| 61 | `parser.add_argument("--interval", type=int, default=60)` | Accept an integer interval in seconds. Without the flag, use 60. |
| 62 | `parser.add_argument("--dummyjson", action="store_true")` | Define an optional switch. `store_true` means the value is false until the operator supplies the flag. |
| 63 | `args = parser.parse_args()` | Parse the actual command-line options into attributes like `args.interval`. |
| 64 | `if args.interval < 1:` | Detect zero or negative intervals before starting a long-running process. |
| 65 | `parser.error("--interval must be positive")` | Display usage and exit with an error. A zero interval could cause continuous polling. |
| 66 | `jobs = [scan_inbox, reconcile_pending_batches]` | Store function objects without parentheses. This builds a list of jobs to call later, in order. |
| 67 | `store_poll = WooCommercePoll(args.interval) if WC_STORE_URL else None` | Create one polling object if a store URL is set. Keeping it outside the loop preserves the delay between passes. The adapter checks credentials when called. |
| 68 | `if args.dummyjson:` | Inspect the optional demo switch. |
| 69 | `jobs.append(ingest_dummyjson)` | Add the demo function to the end of the regular jobs when requested. |
| 70 | `while True:` | Repeat passes until the process stops. |
| 71 | `for job in jobs:` | Select each stored function in order. These jobs run sequentially. |
| 72 | `try:` | Give every job its own error handler so the next job can still run. |
| 73 | `job()` | Call the current function. The first call jumps to line 16. |
| 74 | `except Exception:` | Catch ordinary job errors that reach this level, including a failure in reconciliation. |
| 75 | `LOGGER.exception("Scheduled job %s failed; will retry", job.__name__)` | Log the function name and traceback. The next pass through the loop provides the retry. |
| 76 | `if store_poll is not None:` | Check that there is a store polling object before calling a method on it. |
| 77 | `store_poll.run_if_due()` | Let the object decide whether enough time has passed. A slow request can still delay this single-threaded loop. |
| 78 | `time.sleep(args.interval)` | Sleep once after finishing the pass. A pass taking eight seconds plus a 60-second sleep gives roughly 68 seconds between starts. |

## Check your understanding

**Why avoid sleeping for 15 minutes inside the HTTP error handler?** That would also pause CSV scanning and recovery. Saving a deadline at line 56 lets the rest of the scheduler continue.

Read [the polling tests](../tests/test_source_preservation.py#L149) to see a clock controlled by the test. Continue with **[02 Ingestion](02-ingestion.md)**.
