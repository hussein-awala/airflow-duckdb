# Operating DuckDB tasks

## Connections and concurrent writers

Use a DuckDB connection ID to resolve settings when the task runs. For example,
set this environment variable on the worker, using a path on shared storage
with file locking supported by the filesystem.

```bash
export AIRFLOW_CONN_WAREHOUSE='{"conn_type":"duckdb","host":"/data/warehouse.duckdb","extra":{"config":{"threads":2}}}'
```

Pass `duckdb_conn_id="warehouse"` to the operator, sensor or hook. An explicit task
database takes precedence over Extra's `database` and the Host field. Task config
keys override matching connection config keys.

Put writers in a single-slot Airflow pool. File locks may still conflict with readers.
Set `lock_timeout=5` to retry lock acquisition for up to five seconds. The hook
never replays SQL. Use `transactional=True` for a script that should commit together.
Leave explicit transaction control out of that script. External file writes can
survive a rollback. Use run-specific paths and idempotent export steps.

## MotherDuck

Set Host to `md:warehouse` and put the token in the Airflow connection password
or the worker's `motherduck_token` environment variable. Install a compatible
MotherDuck extension or allow DuckDB to obtain it. Keep tokens out of query strings.
Use `DuckDBHook("warehouse").test_connection()` from a task to check access.

## Result limits

Both operators default to a 48 KiB result limit. The worker also defaults to 1,000
rows. Use distinct column names and project only the fields needed downstream.
Workers estimate UTF-8 JSON size before commit, while pods check the exported JSON
file before sidecar extraction. Custom serializers can add overhead. For larger
results use `COPY` to write Parquet and pass a path downstream.

## Development checks

```bash
uv sync --python 3.13
uv pip install -r requirements-quality.txt
.venv/bin/mypy airflow_duckdb benchmarks
.venv/bin/python -m pytest -q --cov=airflow_duckdb --cov-branch
.venv/bin/python benchmarks/worker.py
```

The benchmark reports median aggregate timings on fresh connections and the cost of
preparing a long script. Compare repeated measurements on similar hardware.

## Update the dependency snapshot

The repository's Snyk project tracks the Python manifest with Poetry. Keep
`poetry.lock` alongside `pyproject.toml` so it has a resolved dependency graph.
The library still publishes dependency ranges. CI installs the wheel separately
for each supported Airflow version.

After changing dependency declarations, regenerate and check the snapshot from
the repository root. Commit the manifest and lock together.

```bash
uvx --python 3.13 --from poetry==2.5.4 poetry lock
uvx --python 3.13 --from poetry==2.5.4 poetry check --lock
```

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
