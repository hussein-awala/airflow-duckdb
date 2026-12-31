# Airflow DuckDB

[![CI](https://github.com/hussein-awala/airflow-duckdb/actions/workflows/ci.yml/badge.svg)](https://github.com/hussein-awala/airflow-duckdb/actions/workflows/ci.yml)

Run [DuckDB](https://duckdb.org/) queries in [Airflow 3](https://airflow.apache.org/).
Use a worker for in-process SQL or launch a Kubernetes pod for isolated compute.
Pass small results through XCom and exchange larger datasets as files.

| Task | API | Example |
| --- | --- | --- |
| Bind parameters and return rows or one value | [DuckDBOperator](#run-on-an-airflow-worker) | [Worker](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/worker.py) |
| Write SQL in Python and map over partitions | [`@task.duckdb`](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/mapping.md) | [Mapped queries](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/mapped.py) |
| Wait for files, tables, views or a query result | [DuckDBSensor](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/worker.md#wait-for-a-producer) | [Shared database](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/connection.py) |
| Check results before publishing an Asset | [DuckDBCheckOperator](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/worker.md#require-boolean-checks) | [Data quality](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/quality.py) |
| Publish Parquet, CSV or JSON with optional checksums | [DuckDBExportOperator](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/export.md) | [File round trip](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/export.py) |
| Load one file or combine partitions in a transaction | [DuckDBImportOperator](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/export.md#load-files-into-a-table) | [Mapped file load](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/combine_files.py) |
| Stream rows and inspect schemas | [DuckDBHook](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#inspect-a-database-from-python) | [Batch processing](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#process-rows-in-batches) |
| Set pod resources and access object storage | [DuckDBPodOperator](#run-in-a-kubernetes-pod) | [MinIO](https://github.com/hussein-awala/airflow-duckdb/tree/main/examples/example1) |

## Quick start

From a checkout, use [uv](https://docs.astral.sh/uv/) and Python 3.13 to run
the worker example against a temporary Airflow database. The example uses
the committed `uv.lock` and needs no cluster or external data.

```bash
(
  set -e
  export AIRFLOW_HOME="$(mktemp -d)"
  export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
  export AIRFLOW__CORE__DAGS_FOLDER="$PWD/examples/local"
  export AIRFLOW__CORE__LOAD_EXAMPLES=False
  export AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED=False
  uv sync --locked --python 3.13 --no-dev --extra local
  .venv/bin/airflow db migrate
  .venv/bin/airflow dags test duckdb_worker
)
```

The `summary` task returns the run ID and a total of 45. The subshell keeps
these Airflow settings local to the example. For a session you can reuse
across tutorials, follow [Start here](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/index.md#run-your-first-dag).

## Install

Airflow DuckDB 0.2.0 requires Python 3.11+ and Apache Airflow 3.x. Stay on
`airflow-duckdb==0.1.2` for Airflow 2 and set
`image="ghcr.io/hussein-awala/airflow-duckdb:0.1.0"` to keep the previous
pod image when `latest` changes. In an existing Airflow 3 environment,
keep your Airflow version pinned when installing the worker extra from PyPI.

```bash
AIRFLOW_VERSION="$(python -c 'from importlib.metadata import version; print(version("apache-airflow"))')"
python -m pip install "apache-airflow==${AIRFLOW_VERSION}" 'airflow-duckdb[local]==0.2.0'
```

| Extra | Install on | Purpose |
| --- | --- | --- |
| `local` | DAG processors and workers running SQL | DuckDB Python driver, versions 1.5 through 2.x |
| `arrow` with `local` | Workers reading Arrow batches | PyArrow |
| `kubernetes` | DAG processors and workers launching pods | CNCF Kubernetes provider 10.25 through 12.x |
| `ui` | Airflow 3.0 API server | [Connection form](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#connections-and-concurrent-writers) labels and placeholders |

For existing pod DAGs, install the now optional `kubernetes` extra. Combine
extras with `'airflow-duckdb[local,kubernetes]==0.2.0'` or use `'.[local,kubernetes]'`
from a checkout. Pin the [pod image](#build-and-test-the-pod-image) for deployment. For older Airflow
versions, see the [compatibility notes](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#verify-a-shared-database-connection).

## Airflow Connections

Use connection type `duckdb`. Set Host to a database file path or set `database` in Extra.
An optional `config` object in Extra supplies DuckDB settings. Explicit task settings take priority.
For MotherDuck use Host `md:warehouse` and store the token in Password, or supply the
`motherduck_token` worker environment variable. Install the matching MotherDuck extension or
allow DuckDB to obtain it. Keep tokens out of DAGs, paths and SQL.

```python
from airflow_duckdb.hooks.duckdb import DuckDBHook

# Inside a task
hook = DuckDBHook(duckdb_conn_id="warehouse", read_only=True, lock_timeout=5)
open_orders = hook.get_scalar("SELECT count(*) FROM orders WHERE status = ?", ["open"])
```

The same `duckdb_conn_id` and `lock_timeout` options work on DuckDBOperator.
A positive timeout retries only database file lock acquisition for that many seconds.
It never replays SQL. Use a single-slot Airflow pool for writers on shared storage.
`DuckDBOperator` and `DuckDBPodOperator` default to a 48 KiB XCom payload budget.
The pod checks the exported file. The worker counts UTF-8 JSON bytes, including Airflow
type metadata, before committing. Custom serializers may add overhead.
Use `max_xcom_bytes=None` to
disable the budget and native serialization check. For exact decimals, UUIDs and binary
values, see [portable JSON results](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#choose-a-worker-result-format).

## Read and write batches

| Workflow | API |
| --- | --- |
| Iterate over bounded batches of tuples | [`get_batches`](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#process-rows-in-batches) |
| Preserve column types in Arrow batches | [`get_arrow_batches`](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#read-arrow-batches) |
| Apply a generator of bound parameter sets atomically | [`run_many`](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#write-batches-in-one-transaction) |
| Combine SQL statements with Python validation | [`transaction`](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#write-batches-in-one-transaction) |
| Send a file path and counts to another task | [`DuckDBExportOperator`](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/export.md) |

## TaskFlow, checks and sensors

In the [tutorial environment](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/index.md), run `.venv/bin/airflow dags test duckdb_quality`. The
[example](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/quality.py) uses `@task.duckdb` to return a
[DuckDBQuery with bound values](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/worker.md#bind-taskflow-values), passes result rows
to a `DuckDBCheckOperator` and publishes an Asset after the check. Checks require
exactly one row with every cell truthy. Enable `profile=True` to log numeric metrics and
attach them to outlet events when DuckDB returns a profile.

Choose one sensor target per task. A `query` checks the first cell, with
`strict_boolean=True` available for Boolean checks. A `table` or `view`
can require specific columns and a minimum row count. A `file_pattern`
can filter by size and age before counting files. Each poke releases its
connection. Use `mode="reschedule"` for long waits and
[`wait_on_lock`](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/worker.md#wait-for-a-producer) for competing writers.

## Move data between tasks

For large results, pass `source=publish.output` from an export to an import.
Only the path, counts and optional checksum travel through XCom. The workers
need access to the same files. Use the [file guide](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/export.md) to choose
a [retry policy](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/export.md#choose-a-retry-policy) and a load mode.
Use `refresh` to preserve an existing table's keys and defaults, or `replace`
to recreate it. Set `min_rows=1` to reject empty inputs.

## Run on an Airflow worker

Use `DuckDBOperator` for in-process execution without a Kubernetes cluster.
The native library is imported only during execution. Each task opens and closes its own connection.
The default database is in memory. Use a persistent path on shared storage for cross-worker access
and serialize writers.

```python
from airflow_duckdb.operators.local import DuckDBOperator

report = DuckDBOperator(
    task_id="daily_report",
    query="SELECT $run AS run_id, count(*) AS records FROM range(100)",
    parameters={"run": "{{ run_id }}"},
    config={"threads": 2},
    do_xcom_push=True,
)
```

SQL files and Jinja templates work just as in the pod operator. Bind values with `?` and a list or
`$name` and a dictionary on the final statement. The default is no XCom. With XCom enabled, the
operator defaults to a list of dictionaries using the final result's column names.
Use [`result_mode="row"` or `"scalar"`](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#choose-a-result-shape) to require
one row and pass a single dictionary or value downstream. Give columns unique
aliases and use Airflow-serializable values. Results larger than `max_xcom_rows` (default 1,000)
raise an error to avoid silently returning partial data. Use LIMIT or export large results with COPY.

Set `transactional=True` to commit a worker script only after SQL execution and result validation
succeed. For example, an INSERT followed by a failing query or an excessive result count rolls back.
Leave BEGIN, COMMIT and ROLLBACK out of these scripts. This option covers transactional database
writes only. File exports and subsequent Airflow XCom storage are outside the transaction.
The default keeps DuckDB's usual transaction behavior. Task cancellation interrupts the active query.

## Run in a Kubernetes pod

Configure the Airflow Kubernetes connection and give the worker permission to launch pods.
The operator forwards KubernetesPodOperator options such as `namespace`, `container_resources`,
`volumes` and `deferrable`. It supplies the CLI arguments itself. Set the Airflow Variable
`duckdb_image` to an image accessible from your cluster.

```python
from airflow.sdk import DAG
from airflow_duckdb.operators.duckdb import DuckDBPodOperator

with DAG("duckdb_report", schedule=None, catchup=False):
    DuckDBPodOperator(
        task_id="summary",
        image="{{ var.value.duckdb_image }}",
        query="SELECT count(*) AS row_count FROM range(100)",
        do_xcom_push=True,
    )
```

### Example DAGs

The four pod DAGs use a MinIO endpoint. Adjust the endpoint in each DAG to match your cluster,
set the `duckdb_s3` Airflow connection login and password, and put the input files in a private
`duckdb` bucket. Keep each SQL file next to its DAG. The tests use local files in place of S3.

| Example | Input | Result |
| --- | --- | --- |
| [Read Parquet](https://github.com/hussein-awala/airflow-duckdb/tree/main/examples/example1) | `flights.parquet` | Five rows in XCom |
| [Monthly export](https://github.com/hussein-awala/airflow-duckdb/tree/main/examples/example2) | `public_chauffeurs.csv` | One file per month and a count in XCom |
| [Resource limits](https://github.com/hussein-awala/airflow-duckdb/tree/main/examples/example3) | Same CSV | Same export with explicit CPU and memory settings |
| [Dynamic mapping](https://github.com/hussein-awala/airflow-duckdb/tree/main/examples/example4) | Same Parquet | A downstream task per flight using recorded air time |

Examples 2 and 3 write the same output path. Enable only one for a given bucket.
The monthly query overwrites that month's Parquet object on a retry.

## S3 and MinIO

Build the image from this checkout or supply a compatible DuckDB CLI with HTTPFS and AWS installed.
For offline extensions, set `image` to your own build. The pod creates a temporary DuckDB S3
secret with the AWS credential chain. Use one of these configurations.

- For workload identity, pass `S3FSConfig(region="eu-west-1")` and configure the pod's service account.
- For an existing Kubernetes Secret, pass `S3FSConfig(secret_name="warehouse-aws")`. Use a dedicated
  Secret in the pod namespace with `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and optionally
  `AWS_SESSION_TOKEN` and `AWS_REGION`. All keys are imported into the container environment.
- For Airflow connection templates, supply both `access_key_id` and `secret_access_key`, plus
  `session_token` for temporary credentials. This creates a Kubernetes Secret per attempt. The Airflow
  Kubernetes client needs create, patch and delete permissions on Secrets. The Secret follows the pod's
  lifetime, including retained pods. Prefer workload identity or an existing Secret to keep credentials
  out of rendered task fields.

For MinIO, set `endpoint="minio:9000"` without a scheme. The default is path-style addressing and TLS.
Set `use_ssl=False` only for HTTP endpoints or `url_style="vhost"` for virtual-hosted buckets.
Use `task.dry_run()` to inspect the generated CLI arguments and Secret references without creating resources.

## DuckDB settings and results

Use a mounted database file across pod runs, or omit `database` for a fresh in-memory session.
Only one process can write to a DuckDB file at a time. Use an Airflow pool to serialize writers.
The database and spill paths refer to the pod filesystem.

```python
DuckDBPodOperator(
    task_id="report",
    database="/data/warehouse.duckdb",
    read_only=True,
    threads=2,
    memory_limit="3GB",
    temp_directory="/scratch/duckdb",
    query="WITH totals AS (SELECT city, sum(amount) AS total FROM sales GROUP BY city) "
    "SELECT * FROM totals ORDER BY total DESC",
    do_xcom_push=True,
    xcom_limit=10,
)
```

With XCom enabled, end your script with a SELECT, WITH ... SELECT, FROM or VALUES query. Earlier
statements run in order. The task returns an array of objects, including an empty array for zero rows.
`xcom_limit` optionally caps the number of returned rows. Use ORDER BY for a predictable subset.
For larger data, COPY to Parquet and return a small summary. The pod runs trusted SQL from CLI
arguments, so keep credentials and sensitive literals out of queries and database paths.

## Development

Use uv from the repository root. The default development group includes
pytest and Ruff. [Additional groups](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#development-checks)
cover storage, quality, documentation and release tools. Use
[the update instructions](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#update-the-dependency-snapshot)
to refresh the lock and the generated dependency inventory for Snyk.

```bash
uv sync --locked --python 3.13
uv run --locked pytest
uv run --locked ruff check .
uv run --locked ruff format --check .
uv build
```

Preview the [guides](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/index.md) with
`uv run --isolated --locked --only-group docs mkdocs serve`. The Documentation
workflow publishes the built HTML as a workflow artifact.

CI tests the wheel and source archive and runs the example DAGs.
It pairs Airflow 3.0 and 3.1 with DuckDB 1.5, and Airflow 3.2, 3.3 and the
latest 3.x with DuckDB 2.x. See the [dependency notes](https://github.com/hussein-awala/airflow-duckdb/blob/main/docs/operations.md#verify-a-shared-database-connection)
when running the DAGs on older Airflow versions.

To test the pod's S3 path locally, run `uv run --locked --group storage pytest -q integration/test_s3_roundtrip.py`.
The test starts a temporary server on loopback, reads CSV, exports Parquet, and checks XCom
using the DuckDB CLI and packaged AWS extensions. It needs no cluster or AWS account.

## Build and test the pod image

For the release image with bundled extensions, set
`image="ghcr.io/hussein-awala/airflow-duckdb:0.2.0"` on `DuckDBPodOperator`.
To build and test your own copy, run these commands from the checkout.

```bash
docker build -t airflow-duckdb:test docker
bash docker/test.sh airflow-duckdb:test
```

The image runs the DuckDB 2.0.1 CLI as UID/GID 10001 with HTTPFS, AWS, Azure, Avro, Iceberg and Delta packaged
for offline use. The smoke test disables networking and checks credentials, JSON output and SQL failures.
Give this user write access to any mounted workspace, spill directory and XCom volume. For Kubernetes,
push your build to a registry accessible to your cluster and set `image=` to that immutable tag.
The Docker release workflow also supports manual builds.

### Lakehouse and cloud storage

The default pod uses the upstream DuckDB 2.0.1 CLI pinned by digest. For offline extension
loading, build the image from this checkout and set `image` explicitly. The image includes
Delta, Iceberg and Avro. Load them in a pod with `extensions=("delta", "iceberg")`.
See [the example SQL](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/lakehouse/compare.sql) and run it against two temporary tables
created by independent writers with the following commands.

```bash
uv run --locked --python 3.13 --group storage pytest -q integration/test_lakehouse.py
```

Pass `azure=AzureBlobConfig(account_name="examplestore")` for the Azure SDK credential
chain or add `secret_name` to supply Azure SDK environment variables. Use
`gcs=GCSConfig(secret_name="gcs-hmac")` with a dedicated Kubernetes Secret containing
`GCS_KEY_ID` and `GCS_SECRET` HMAC credentials. Both classes live in `airflow_duckdb.storage`.
Only reference Secrets in the task namespace. All keys in each Secret enter the pod
environment. The operator creates temporary DuckDB secrets for the current process.
Use paths like `az://reports/daily.parquet` and `gs://example-bucket/daily.parquet`.
