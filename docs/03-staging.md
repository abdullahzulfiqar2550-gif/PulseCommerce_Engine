[File order](../README.md#file-order) / [01 Scheduler](01-scheduler.md) / [02 Ingestion](02-ingestion.md) / [03 Staging](03-staging.md)

# 03 · Staging — how do we preserve the input?

Open [`step_03_staging.py`](../src/pulsecommerce/step_03_staging.py) alongside this lesson. The numbers match the source. Blank lines separate sections and are omitted.

**Staging** means keeping a copy of the input so another process can read it later. Step 02 calls the writer at line 9 before publishing a message. [The worker](../src/pulsecommerce/step_05_worker.py#L62) calls the reader at line 33 using metadata from PostgreSQL. [Replay](../src/pulsecommerce/step_08_replay.py#L12) can also use that reader.

Follow a file named `orders.csv`. The source keeps its name in the input reference. The staging area gives the copy a generated name. For an illustrative shortened ID of `b7`, the path changes from `b7.tmp` to `b7.csv`. Actual IDs are full UUIDs.

## Imports

| Line | Python | What it does and why |
| ---: | --- | --- |
| 1 | `import hashlib` | Use Python's hashing library to calculate the same checksum during writing and reading. |
| 2 | `import os` | Access operating-system operations for syncing a file and replacing a filename. |
| 3 | `import uuid` | Generate a fresh random identifier so separate imports receive separate names. |
| 4 | `from pathlib import Path` | Import the path type used in the reader's annotation. |
| 6 | `from pulsecommerce.config import STAGING_ROOT` | Load the configured base folder. [The default](../src/pulsecommerce/config.py#L9) is `data/staging/raw` under the project. |

## Write a complete file

| Line | Python | What it does and why |
| ---: | --- | --- |
| 9 | `def stage_payload(payload: bytes, suffix: str = ".json") -> tuple[str, str]:` | Define a writer taking bytes and an optional extension. JSON is the default. `tuple[str, str]` describes the pair of text values returned at line 30. |
| 10 | `if suffix not in {".json", ".csv"}:` | Allow only the two file extensions used by this pipeline. This checks the requested filename ending, without parsing the content. |
| 11 | `raise ValueError("Staged payloads must be JSON or CSV")` | Reject unsupported extensions before any file is created. |
| 13 | `STAGING_ROOT.mkdir(parents=True, exist_ok=True)` | Create the staging folder and any missing parents. Repeated calls can reuse an existing folder. |
| 14 | `batch_id = str(uuid.uuid4())` | Generate a random version 4 UUID and convert it to text for use in filenames and database records. |
| 15 | `relative_path = batch_id + suffix` | Combine the ID and the accepted extension to form the relative filename. |
| 16 | `final_path = STAGING_ROOT / relative_path` | Join the root and relative filename with the path operator. This is the name a future reader will use. |
| 17 | `temporary_path = STAGING_ROOT / (batch_id + ".tmp")` | Give the unfinished work a temporary name in the same directory so the final rename stays on the same filesystem. |
| 18 | `checksum = hashlib.sha256(payload).hexdigest()` | Compute the SHA-256 checksum over the provided bytes. `hexdigest()` yields 64 hexadecimal characters that can be stored and compared later. |
| 20 | `try:` | Start the operations whose failure should trigger temporary-file cleanup. |
| 21 | `with temporary_path.open("xb") as staged_file:` | Open a new file with `x` for exclusive creation and `b` for binary writing. The context manager closes the file as the block ends. |
| 22 | `staged_file.write(payload)` | Write the supplied bytes unchanged. This avoids text encoding and newline conversions. |
| 23 | `staged_file.flush()` | Flush Python's buffered writes to the operating system so the next line can request a disk sync. |
| 24 | `os.fsync(staged_file.fileno())` | Get the open file's numeric handle with `fileno()` and ask the operating system to synchronize the file's buffered data to storage. |
| 25 | `os.replace(temporary_path, final_path)` | After the file closes, publish it under the final name with a single replace operation. On a filesystem supporting atomic replacement, readers opening that name never see a partially written copy. |
| 26 | `except Exception:` | Handle an ordinary exception during creation, writing, syncing, closing or replacement. |
| 27 | `temporary_path.unlink(missing_ok=True)` | Attempt to delete the temporary file. `missing_ok=True` tolerates an already absent file. |
| 28 | `raise` | Re-raise the original exception after cleanup. The importer should stop before queuing work for a failed write. |
| 30 | `return batch_id, checksum` | Return the file identifier and content checksum. Step 02 combines the ID with the extension again to store the relative path. |

**Why three operations at lines 23–25?** Flushing moves data out of Python's buffer. Syncing asks the operating system to persist the file data. Replacing controls when the final name becomes visible. These steps address different failure modes. The later database insert and Redis publish each have their own failure handling.

## Read and verify

| Line | Python | What it does and why |
| ---: | --- | --- |
| 33 | `def read_staged_payload(relative_path: str, expected_checksum: str) -> bytes:` | Accept the stored relative name and expected checksum. Promise bytes on success. A mismatch raises an exception. |
| 34 | `from pulsecommerce.config import staging_path` | Import the path-checking helper inside this function. The import runs when the reader is called. Its [implementation](../src/pulsecommerce/config.py#L37) owns the directory rules. |
| 36 | `path: Path = staging_path(relative_path)` | Resolve and check the path before opening it. The helper rejects absolute paths, backslashes and resolved paths outside the staging directory. `: Path` documents the variable's type. |
| 37 | `payload = path.read_bytes()` | Load the staged bytes. This function reads the whole file so it can return the complete payload to the converter. |
| 38 | `actual_checksum = hashlib.sha256(payload).hexdigest()` | Calculate a fresh digest from what is on disk using the same algorithm and representation as line 18. |
| 39 | `if actual_checksum != expected_checksum:` | Compare the new checksum with the expected value obtained from registration. |
| 40 | `raise ValueError("Staged payload checksum does not match batch metadata")` | Raise a clear error before normalization if the file content has changed. |
| 41 | `return payload` | Return the verified bytes. The worker can now pick the appropriate CSV or JSON converter. |

## Try a round trip

Predict what will change if you save identical data twice. Then run this in PowerShell from the repository root with the Python dependencies available. The exercise uses a temporary directory. It sets both modules' `STAGING_ROOT` names because line 6 binds a local name in the staging module while the path helper reads the name in the configuration module.

```powershell
$env:PYTHONPATH = "$PWD\src"
@'
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from pulsecommerce import config, step_03_staging as staging

with TemporaryDirectory() as directory:
    root = Path(directory)
    with patch.object(staging, "STAGING_ROOT", root), patch.object(config, "STAGING_ROOT", root):
        data = b'{"carts":[]}'
        first, checksum = staging.stage_payload(data)
        second, other_checksum = staging.stage_payload(data)
        filename = first + ".json"
        print("Different IDs", first != second)
        print("Same checksum", checksum == other_checksum)
        print("Original bytes", staging.read_staged_payload(filename, checksum) == data)
        (root / filename).write_bytes(b'{"carts":[1]}')
        try:
            staging.read_staged_payload(filename, checksum)
        except ValueError as error:
            print(error)
'@ | python -B -
```

Expected output

```text
Different IDs True
Same checksum True
Original bytes True
Staged payload checksum does not match batch metadata
```

The final error is intentional. The example changes the first file and verifies it against the original checksum. A batch ID answers **which import?** A checksum answers **do the bytes still match?** Neither one identifies the purchase inside the file.

See [the staging tests](../tests/test_staging.py) for a successful read, a mismatched checksum and an attempted path outside the folder. Next, open [04 Streams](../src/pulsecommerce/step_04_streams.py#L41) and find the five fields sent to Redis. Which one points back to the file?
