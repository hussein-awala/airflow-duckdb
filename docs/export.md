# Publish a query result as a file

Use `DuckDBExportOperator` when a downstream task needs more data than fits in
XCom. DuckDB writes one file directly. Python receives its absolute path, row
count and byte size. The extension selects Parquet, CSV with a header, or a JSON
array.

## Run the example

Use the environment from [Start here](index.md). The example runs on one worker.
Give each run a fresh directory, then inspect the file.

```bash
export RESULT_DIR="$(mktemp -d)"
.venv/bin/airflow dags test duckdb_export --conf "{\"output_dir\":\"$RESULT_DIR\"}"
.venv/bin/python - <<'PY'
import os
from pathlib import Path
import duckdb

path, = Path(os.environ["RESULT_DIR"]).glob("*.parquet")
with duckdb.connect() as conn:
    print(conn.execute("SELECT count(*), sum(i) FROM read_parquet(?)", [str(path)]).fetchone())
PY
```

Expect `(10000, 49995000)`. The [example DAG](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/export.py)
passes `publish.output` as a bound parameter and checks both numbers in DuckDB.
With separate workers, mount the same directory at the same path on every worker.

## Choose a retry policy

- By default a second publisher gets `FileExistsError`. This requires a filesystem
  that supports hard links. Concurrent tasks cannot silently replace each other's output.
- Set `overwrite=True` to replace the previous file atomically on success. Give each
  task instance its own destination. Concurrent replacements are last-writer-wins.
- Use `min_rows` to reject short results before publication. The default allows empty results.

Supply a single SELECT query, inline or in a templated SQL file. Bind data values
with `parameters`. Create the parent directory before the task runs. The operator
stages output in a temporary directory next to the destination and closes DuckDB
before publishing. A query or row-count failure leaves existing output untouched.
A hard process kill can leave a hidden staging directory. Airflow metadata and
filesystem changes are separate, so a task retry may find an already published file.

## Use the metadata

The return value has keys `path`, `rows` and `bytes`. Set `do_xcom_push=False`
to skip it. Declared Asset outlets also receive the metadata under
`extra["duckdb_export"]`. For remote object storage use native DuckDB `COPY`
and a storage-specific publication strategy. This operator only accepts local
or mounted filesystem paths.
