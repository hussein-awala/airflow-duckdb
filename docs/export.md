# Export and import files

Use `DuckDBExportOperator` when a downstream task needs more data than fits in
XCom. DuckDB writes one file directly. Python receives its absolute path, row
count and byte size, plus an optional checksum. Use `DuckDBImportOperator`
to load one or more files into a persistent table. The filename selects the format.

| Suffix | Contents |
| --- | --- |
| `.parquet` | Parquet with DuckDB's default compression or a chosen codec |
| `.csv` | CSV with a header |
| `.json` | One JSON array |
| `.jsonl`, `.ndjson` | One JSON object per line |

Append `.gz` to a text suffix for gzip, for example `orders.jsonl.gz`. For
Parquet set `parquet_compression` to `zstd`, `snappy`, `gzip` or `uncompressed`.
Parquet compression is internal, so keep the `.parquet` suffix.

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
passes `publish.output` to an import task, then verifies the resulting table in
a separate read-only connection. The example creates a database next to the file.
With separate workers, mount the same directory at the same path on every worker.

## Choose a retry policy

- By default a second publisher gets `FileExistsError`. This requires a filesystem
  that supports hard links. Concurrent tasks cannot silently replace each other's output.
- Set `overwrite=True` to replace the previous file atomically on success. Give each
  task instance its own destination. Concurrent replacements are last-writer-wins.
- Use `min_rows` and `max_rows` for inclusive row limits. Set both to the same
  value to require an exact count. Empty results are allowed by default.
- Set `max_bytes` to cap the final file size after compression. DuckDB finishes
  the staged file before these checks, so allow space for it. Exceeding a limit
  fails the task and leaves any previous file in place.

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

## Load files into a table

Use `DuckDBImportOperator` from `airflow_duckdb.operators.import_file` with
a persistent `database` or `duckdb_conn_id`. Pass a path or glob ending in
one of the formats above, or set `source=publish.output` to consume an export.
DuckDB reads files directly. The table schema is inferred from the source for
creation and replacement. Use a pre-existing schema and unquoted argument
values for `schema` and `table`. Dots inside either name are literal.

| Mode | Behavior on a retry |
| --- | --- |
| `create` (default) | Fails if the target already exists |
| `replace` | Recreates the table, including its schema, so previous constraints and indexes are lost |
| `refresh` | Deletes rows and inserts by name in one transaction, preserving an existing table's schema, defaults, indexes and constraints |
| `append` | Inserts into an existing table by column name. A retry can add duplicate rows |

Set `min_rows` or `max_rows` to validate the number of incoming rows before
commit. With export metadata the import also checks the reported row count.
A failed check or SQL error rolls back the load, including a replacement.
Matching row counts alone cannot detect changes to individual values.
Use `min_rows=1` with `refresh` when an empty file should leave existing data
in place. A refresh requires an existing table and respects foreign keys.

The task returns `schema`, `table` and `rows`. Use `do_xcom_push=False` to skip
the return value. Asset outlets receive the same metadata in
`extra["duckdb_import"]`. For custom parsing or upserts, use
`DuckDBOperator` with the appropriate DuckDB reader and SQL.

## Match CSV settings

Pass the same options to the export and import operators. The file metadata
does not carry parsing settings. For example, use `csv_delimiter="|"`,
`csv_header=True` and `csv_null="NA"` on both sides for pipe-delimited data.
These options also work with gzip.

- Use one ASCII separator such as a tab (`"\t"`). Double quotes, NUL and
  line breaks are reserved.
- Exports include a header by default. Imports normally detect it. Set
  `csv_header=False` for headerless files and omit named `column_types`.
- With an explicit NULL marker, unquoted `NA` represents SQL NULL, quoted
  `"NA"` stays text and an empty string stays empty in a VARCHAR column.
  Keep the marker free of the separator, double quotes, NUL and line breaks.

## Try a checked refresh

Run this standalone example with the Python environment from [Start here](index.md).
It keeps a leading zero in an identifier and verifies that the table default
survives two refreshes. The temporary directory is removed on exit.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.import_file import DuckDBImportOperator

with TemporaryDirectory() as folder:
    path = Path(folder) / "orders.csv"
    path.write_text("code|amount\n007|45\n", encoding="utf-8")
    database = str(Path(folder) / "orders.duckdb")
    hook = DuckDBHook(database=database)
    hook.run("CREATE TABLE orders(code VARCHAR PRIMARY KEY, amount INT, active BOOLEAN DEFAULT true)")
    load = DuckDBImportOperator(
        task_id="refresh_orders",
        source=str(path),
        database=database,
        table="orders",
        mode="refresh",
        csv_delimiter="|",
        column_types={"code": "VARCHAR"},
        min_rows=1,
    )
    for _ in range(2):
        assert load.execute(context={})["rows"] == 1
    assert hook.get_records("FROM orders") == [("007", 45, True)]
```

In a DAG, declare the operator once and let Airflow execute it. For
a replacement that changes the table schema, use `mode="replace"`.

## Preserve types when loading text

To keep identifiers as strings and amounts as exact decimals, pass
`column_types={"code": "VARCHAR", "amount": "DECIMAL(9,2)"}` to
`DuckDBImportOperator`. The mapping goes to DuckDB as a bound parameter.

- CSV uses a header when types are supplied. Overrides follow column names, so
  column order can change. DuckDB infers the remaining columns.
- JSON and JSON Lines use the mapping as the complete output schema. Include
  every field you need. Extra fields are omitted and missing fields can become
  NULL. This also supplies a schema for an empty JSON array.
- Parquet supplies its own types. Omit `column_types` for Parquet.

Check conversions with representative files before replacing a table. A
conversion error rolls back the transaction.

## Verify an exported file

Use `checksum=True` on the export and pass `source=publish.output` to the
import. The export adds a lowercase `sha256` digest to XCom and Asset metadata
before publication. The digest covers the final bytes, including compression.
This adds one sequential file read on each side.

Import treats an export path literally, even if its name contains brackets.
It checks the reported byte size and optional checksum before opening the
database, then checks the file identity, size and modification time again
before commit. A detected change fails the task. Use immutable, run-specific
paths because these checks cannot prevent concurrent writes. Plain string
paths still allow globs and carry no integrity metadata.

## Combine partitions

Pass a non-empty list of literal local paths or a sequence of export results
such as `source=[east.output, west.output]`. Each path must be distinct and
use the same reader. A single string still accepts a glob. With export results,
the import checks every file and compares the total inserted count with the
sum of the reported rows. The transaction covers the entire group.

- `union_by_name=True` aligns different file schemas by name. Missing values
  become NULL. DuckDB may use more memory to inspect every file.
- `filename_column="source_file"` adds a column with each row's input path.
  Choose a name absent from the source data.
- `hive_partitioning=True` reads partition columns from directories such as
  `region=west`. Set it to `False` to ignore them or omit it for DuckDB's
  automatic detection.

Include the extra columns in any existing destination table. File order does
not guarantee query result order. Use an explicit ORDER BY when reading.

Run the [mapped import example](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/combine_files.py)
with `.venv/bin/airflow dags test duckdb_combine_files`. Two tasks publish
separate Parquet files. One task consumes their metadata, then a read-only
check verifies 20 distinct IDs, two input files and a total of 190. The
example uses `/tmp` on a single worker. On distributed workers set the
`output_dir` DAG parameter to a shared directory.
