# Drive9 Python SDK

A test runner saves a failure report in [Drive9](https://github.com/mem9-ai/drive9).
A retry reports success. How can the next worker still see which test failed?

## Install from source

Use Python 3.9+ in a virtual environment. From the repository root, run

```bash
python -m pip install ./clients/drive9-py
```

## Hand a report to another worker

Set `DRIVE9_SERVER` and `DRIVE9_API_KEY` together in your environment for a
disposable workspace with read, write and delete access. Keep the key out of
source files. The example uses two clients and a unique path. It needs no
mount or pre-existing files.

```python
import os
from uuid import uuid4

from drive9 import Client, ConflictError

server = os.getenv("DRIVE9_SERVER", "").strip()
key = os.getenv("DRIVE9_API_KEY", "").strip()
if not server or not key:
    raise SystemExit("Set DRIVE9_SERVER and DRIVE9_API_KEY for a test workspace")

runner = Client(server, api_key=key)
worker = Client(server, api_key=key)
path = f"/report-{uuid4().hex}.txt"
print(path)

report = b"failed: test_checkout"
runner.write(path, report, expected_revision=0)
try:
    worker.write(path, b"passed", expected_revision=0)
except ConflictError:
    print("Duplicate rejected (409)")
else:
    raise RuntimeError("Duplicate write unexpectedly succeeded")

saved = worker.read(path)
if saved != report:
    raise RuntimeError("The original report changed")
print(saved.decode())
worker.delete(path)
```

After the path, you should see

```text
Duplicate rejected (409)
failed: test_checkout
```

`expected_revision=0` creates the file only if the path is absent. In a real
job, give all attempts the same path for the same run and keep the file until
the retry window closes. Deleting it makes the path available again. Without
the condition, a later write can replace the report.

The example deletes its file after reading it. If it stops early, inspect the
printed path before cleaning up. In production, check what caused a conflict
before treating it as a duplicate.

## Other operations

Use these methods on either client.

| Task | Methods |
| --- | --- |
| Inspect files and directories | `client.stat(path)`, `client.list(directory)` |
| Organize files | `client.mkdir(directory)`, `client.copy(src, dst)`, `client.rename(src, dst)` |
| Remove a directory tree | `client.remove_all(directory)` retries a 503 with backoff |
| Search by contents or name | `client.grep("failed", directory, limit=10)`, `client.find(directory, {"name": "*.txt"})` |
| Query metadata | `client.sql(query)` |
| Transfer large files | `client.write_stream(path, file_obj, size=size)`, `client.read_stream(path)` (close the returned stream) |

## Run tests

From `clients/drive9-py`, install the test dependencies and run the unit tests.

```bash
python -m pip install -e ".[dev]"
python -m pytest tests/test_client.py tests/test_stream.py tests/test_vault.py
```

The [integration tests](tests/test_integration.py) and [end-to-end tests](tests/test_e2e.py)
write to a live workspace. Check their connection settings before running the full suite.
