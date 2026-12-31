# Operating DuckDB tasks

## Connections and concurrent writers

In Airflow Connections choose **DuckDB**. Set **Database path or MotherDuck URI**
(Host) to a file path or `md:warehouse`. Leave **MotherDuck token** (Password)
empty for local databases. Put optional DuckDB settings in Extra. The connection
form hides Login, Port and Schema because the hook does not use them.

Airflow 3.0 needs WTForms for hook-based display settings. Install the `ui`
extra on the API server if the labeled fields are missing, then restart it.
Airflow versions that read declarative form metadata can display these fields
directly. Workers do not need the `ui` extra.

Use a DuckDB connection ID to resolve settings when the task runs. For example,
set this environment variable on the worker, using a path on shared storage
with file locking supported by the filesystem.

```bash
export AIRFLOW_CONN_WAREHOUSE='{"conn_type":"duckdb","host":"/data/warehouse.duckdb","extra":{"config":{"threads":2}}}'
```

Pass `duckdb_conn_id="warehouse"` to the operator, sensor or hook. An explicit task
database takes precedence over Extra's `database` and the Host field. Task config
keys override matching connection config keys. A read-only task always takes
precedence over an `access_mode` setting in either configuration.

`DuckDBHook("warehouse").test_connection()` opens an existing database file
read-only and executes `SELECT 1`. A missing file fails the test without
creating a database. This checks readability. Use a normal writer task to
initialize a new file. An in-memory test stays in memory.

Put writers in a single-slot Airflow pool. File locks may still conflict with readers.
Set `lock_timeout=5` to retry lock acquisition for up to five seconds. The hook
never replays SQL. Use `transactional=True` for a script that should commit together.
Leave explicit transaction control out of that script. External file writes can
survive a rollback. Use run-specific paths and idempotent export steps.

## Verify a shared database connection

Use the [quick start](index.md) environment. This example creates a fresh
directory and points the `duckdb_demo` Airflow connection at a file inside it.
Keep the example separate from your production connections.

```bash
export DEMO_DIR="$(mktemp -d)"
export AIRFLOW_CONN_DUCKDB_DEMO="$(.venv/bin/python - <<'PY'
import json
import os

print(json.dumps({
    "conn_type": "duckdb",
    "host": os.path.join(os.environ["DEMO_DIR"], "demo.duckdb"),
    "extra": {"config": {"threads": 2}},
}))
PY
)"
.venv/bin/airflow dags test duckdb_connection
.venv/bin/airflow dags test duckdb_connection
```

The [connection DAG](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/connection.py)
upserts two orders in one transaction. A sensor waits for both rows. A read-only
task checks the count, the total of 45 and the two-thread setting from Extra.
Both runs should succeed with two rows in the file. On distributed workers use
a shared path and make the connection available to each task.

In local testing, Airflow 3.0.6 with `cryptography` 51.0.1 reported a missing
connection when reading Extra. The underlying error mentioned
`MultiFernet.is_encrypted`. The Airflow 3.0 CI job uses `cryptography<51`
and passed locally with 50.0.2. The current Airflow 3.x job and the published
provider retain their normal dependency ranges.

On Airflow 3.2.2, a task can fail before running SQL even when all unit tests
pass. We reproduced a Pydantic discriminator error with FastAPI 0.170.8 and
a missing `svcs_registry` with svcs 26.2.0. The 3.2 CI job uses
`fastapi==0.136.1` and `svcs==25.1.0` from the
[Airflow 3.2.2 constraints](https://github.com/apache/airflow/blob/constraints-3.2.2/constraints-3.12.txt).
Use the constraints matching your Airflow and Python versions.

## MotherDuck

Set Host to `md:warehouse` and put the token in the Airflow connection password
or the worker's `motherduck_token` environment variable. Install a compatible
MotherDuck extension or allow DuckDB to obtain it. Keep tokens out of query strings.
Use `DuckDBHook("warehouse").test_connection()` from a task to check access.

## Result limits

`DuckDBOperator` and `DuckDBPodOperator` default to a 48 KiB result limit.
The worker also defaults to 1,000 rows. Use distinct column names and project only the fields needed downstream.
The worker counts UTF-8 JSON bytes using the Airflow SDK representation,
including type metadata. With `transactional=True` an unsupported result or size
violation rolls back the transaction. A custom XCom backend can still fail after
commit. With a custom backend that accepts additional native types, use
`max_xcom_bytes=None` to disable the default backend check and byte budget.
Pods check the exported JSON file before sidecar extraction.

## Choose a result shape

With XCom enabled on `DuckDBOperator` or `@task.duckdb`, choose a shape for
the final query. Both single-result modes reject missing or extra rows. A
failure rolls back database writes when `transactional=True`.

| `result_mode` | Example output from `SELECT 42 AS total` |
| --- | --- |
| `"rows"` (default) | `[{"total": 42}]` |
| `"row"` | `{"total": 42}` |
| `"scalar"` (exactly one column) | `42` |

A scalar SQL NULL returns Python `None`, which Airflow can treat as no result.
Use row mode to keep a named NULL field. The byte limit applies to the selected
shape. The [mapping example](mapping.md) combines one dictionary per partition.
`DuckDBCheckOperator` retains its Boolean assertion result.

## Choose a worker result format

`DuckDBOperator` and `@task.duckdb` return native Python values by default. Their
round trip through XCom depends on the Airflow version and backend. For a stable
JSON representation, set `xcom_format="json"` when returning rows. This works
recursively inside lists and structures. Conversion preserves the selected result shape.

| DuckDB result | JSON representation |
| --- | --- |
| DECIMAL, UUID, INTERVAL | String |
| DATE, TIME, TIMESTAMP, TIMESTAMPTZ | ISO 8601 string |
| BLOB | Base64 string |
| Integer, finite float, boolean, string, NULL | Corresponding JSON value |

Use string keys for maps. Non-finite floats fail JSON validation. The
[quality DAG](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/quality.py)
checks a high-precision decimal and binary value after they pass between tasks.

## Development checks

Use [uv](https://docs.astral.sh/uv/) at the repository root. Start a fresh
project environment with `uv sync --locked --python 3.13`. The default
development group installs both execution modes, Arrow, the UI dependencies,
pytest and Ruff. Use the other groups only when needed.

| Group | Included tools | Run from the checkout |
| --- | --- | --- |
| `dev` (default) | Tests and lint | `uv run --locked pytest -q` |
| `quality` | mypy and coverage | `uv run --locked --group quality mypy airflow_duckdb benchmarks` |
| `storage` | Local S3 server, DuckDB CLI, Delta and Iceberg | `uv run --locked --group storage pytest -q integration` |
| `docs` | MkDocs | `uv run --isolated --locked --only-group docs mkdocs serve` |
| `release` | Twine | `uv run --isolated --locked --only-group release twine check --strict dist/*` |

For the full local check, run the commands below. The benchmark reports median
aggregate timings on fresh connections and the cost of preparing a long script.
Compare repeated measurements on similar hardware.

```bash
uv sync --locked --python 3.13 --all-groups --all-extras
uv pip check
.venv/bin/ruff check .
.venv/bin/ruff format --check .
.venv/bin/mypy airflow_duckdb benchmarks
.venv/bin/python -m pytest -q --cov=airflow_duckdb --cov-branch
.venv/bin/python -m pytest -q integration
.venv/bin/python benchmarks/worker.py
.venv/bin/python scripts/check_docs.py docs/worker.md docs/export.md docs/operations.md docs/storage.md
.venv/bin/mkdocs build --strict
```

## Test a source archive

The source archive includes example DAGs and SQL. Tests generate small CSV and
Parquet inputs when the demo datasets are absent. After the full sync above,
build both distributions and run the packaged tests outside the checkout.

```bash
(
  set -e
  python="$PWD/.venv/bin/python"
  archive="$(mktemp -d)"
  uv build --out-dir "$archive"
  .venv/bin/twine check --strict "$archive"/*
  tar -xzf "$archive"/*.tar.gz --strip-components=1 -C "$archive"
  cd "$archive"
  "$python" -m pytest -q tests
)
```

## Update the dependency snapshot

The repository uses `pyproject.toml` for dependencies and `uv.lock` for exact
versions. The repository scanner reads `requirements.txt`, a generated
inventory of the locked dependencies across all extras and groups. The
repository's `.snyk` file selects Python 3.13 for this scan. Install with
`uv sync` and regenerate the inventory after updating the lock. Commit the
manifest, lock and export together.
Use `uv lock --upgrade-package pyarrow` for a targeted update. To refresh
all versions allowed by the manifest, run the following commands and then
repeat the [development checks](#development-checks).

```bash
uv lock --upgrade
uv lock --check
uv export --locked --all-groups --all-extras --no-emit-project --no-hashes --no-annotate -o requirements.txt
git diff -- pyproject.toml uv.lock requirements.txt
```

CI uses locked environments for quality, examples, storage and cluster tests.
The wheel compatibility matrix resolves each Airflow and DuckDB combination
separately. This verifies older supported versions even when the lock selects
newer releases. The package publishes compatible version ranges. Use your
deployment's Airflow constraints when installing into an existing environment.

## Read Arrow batches

Install `.[local,arrow]` on workers that need PyArrow. For columnar processing,
`get_arrow_batches` exposes a PyArrow RecordBatchReader with the query schema,
including when no rows match. It accepts a single SELECT with optional bound
parameters. Consume the reader inside the context to release the file lock
even if you exit early.

```python
from airflow_duckdb.hooks.duckdb import DuckDBHook

hook = DuckDBHook()
with hook.get_arrow_batches("FROM range($n)", {"n": 10000}, batch_size=2048) as reader:
    assert reader.schema.names == ["range"]
    assert sum(batch.num_rows for batch in reader) == 10000
```

This avoids building Python tuples for each row. The batch size controls
the Arrow output. DuckDB can still use memory for query execution. Write large
results to shared storage and send only metadata through XCom.

## Process rows in batches

Use `get_records` for small results and `get_batches` to limit the number of
rows fetched into Python at once. Both accept named and positional parameters
and return rows as tuples. Keep iteration inside the context manager so the
connection is released on completion, early exit or an exception.

```python
from airflow_duckdb.hooks.duckdb import DuckDBHook

hook = DuckDBHook()
with hook.get_batches("FROM range(?)", [10000], batch_size=512) as batches:
    total = sum(len(batch) for batch in batches)
assert total == 10000
assert hook.get_records("SELECT ? AS total", [total]) == [(10000,)]
```

The query executes once. This bounds the Python batch size, while DuckDB can
still use memory or spill to disk for sorting and aggregation.

## Write batches in one transaction

Pass an iterable of positional or named parameter sets to `run_many`. A failure
in the iterator or SQL rolls back all batches. An empty iterator returns zero
without opening a database. The result counts input parameter sets, even if an
update matches no rows.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from airflow_duckdb.hooks.duckdb import DuckDBHook

with TemporaryDirectory() as folder:
    hook = DuckDBHook(database=str(Path(folder) / "inventory.duckdb"))
    hook.run("CREATE TABLE stock (id INTEGER PRIMARY KEY, units INTEGER)")
    rows = ((i, 2) for i in range(100))
    assert hook.run_many("INSERT INTO stock VALUES (?, ?)", rows, batch_size=25) == 100
    with hook.transaction() as conn:
        conn.execute("UPDATE stock SET units = units - 1 WHERE id = ?", [7])
        if conn.execute("SELECT min(units) FROM stock").fetchone()[0] < 0:
            raise ValueError("Insufficient stock")
```

Use the yielded connection for all statements in `transaction()`. Other hook
methods open independent connections. Let the context manager commit or roll
back. External file writes are outside the transaction. For large files prefer
a single `INSERT INTO ... SELECT ... FROM read_parquet(...)` over Python rows.

## Inspect a database from Python

Use `DuckDBHook(database=path, read_only=True)` to inspect an existing file.
Each method opens its own connection. Use a single transaction if several
reads must observe the same snapshot.

- `hook.table_exists("orders", schema="sales")` checks for a physical table.
- `hook.get_columns("orders", schema="sales")` returns the declared names and
  DuckDB types in column order. Views are included. A missing object returns
  an empty dictionary. Schema and object names are separate, literal values.
- `hook.get_scalar("SELECT count(*) FROM sales.orders WHERE id > ?", [42])`
  requires one SELECT with one row and one column. SQL NULL returns `None`.
  An empty result or an extra row or column raises `ValueError`.
- `hook.get_dict_batches` works like `get_batches` and returns dictionaries
  keyed by column name. Use unique SQL aliases. Close the context when you
  stop iterating to release the connection.
