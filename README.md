# Airflow DuckDB

[![CI](https://github.com/hussein-awala/airflow-duckdb/actions/workflows/ci.yml/badge.svg)](https://github.com/hussein-awala/airflow-duckdb/actions/workflows/ci.yml)

Run [DuckDB](https://duckdb.org/) SQL from [Apache Airflow](https://airflow.apache.org/).
Operators accept inline SQL and templated `.sql` or `.sql.j2` files.

| Operator | Where SQL runs | Choose it for |
| --- | --- | --- |
| [DuckDBOperator](#run-on-an-airflow-worker) | Airflow worker | Local files, bound parameters and small queries |
| [DuckDBExportOperator](docs/export.md) | Airflow worker | Atomic Parquet, CSV, JSON and JSON Lines files with optional compression |
| [DuckDBImportOperator](docs/export.md#load-files-into-a-table) | Airflow worker | Transactional file loads into persistent tables |
| [DuckDBPodOperator](#run-in-a-kubernetes-pod) | Dedicated Kubernetes pod | Independent CPU and memory limits, mounted volumes and S3 |

See the [tutorials](docs/index.md) for TaskFlow, Assets, storage and operations. Preview
the searchable documentation site with `uvx --from mkdocs==1.6.1 mkdocs serve`.
The Documentation workflow builds the site and uploads the HTML artifact.

## Install

The main branch targets Python 3.11+ and Apache Airflow 3.x. Pod tasks also require the CNCF
Kubernetes provider 10.25 through 12.x. Airflow 2 users should stay on their existing release.
To try the unreleased code, run these commands from a checkout in an existing Airflow environment.

```bash
AIRFLOW_VERSION="$(python -c 'from importlib.metadata import version; print(version("apache-airflow"))')"
python -m pip install "apache-airflow==${AIRFLOW_VERSION}" '.[local]'
```

Install on the DAG processor and workers. For pod-only deployments, replace `'.[local]'` with `'.[kubernetes]'`
to omit the DuckDB Python package. Use `'.[local,kubernetes]'` for both, or
`'.[local,arrow]'` for worker tasks that read Arrow batches. Build the [pod image](#build-and-test-the-pod-image)
separately. Pin both the source revision and image tag for deployments.
For Airflow 3.0 API servers, install the `ui` extra to enable the
[DuckDB connection form](docs/operations.md#connections-and-concurrent-writers).

## Quick start

Run the [worker DAG](examples/local/worker.py) from a checkout with uv. The temporary Airflow
home keeps the example metadata database separate from an existing installation.

```bash
(
  export AIRFLOW_HOME="$(mktemp -d)"
  export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
  export AIRFLOW__CORE__DAGS_FOLDER="$PWD/examples/local"
  export AIRFLOW__CORE__LOAD_EXAMPLES=False
  export AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED=False
  uv run --no-dev --extra local airflow db migrate
  uv run --no-dev --extra local airflow dags test duckdb_worker
)
```

When using an existing Airflow 3.0.6 environment, follow the
[Airflow constraints](https://github.com/apache/airflow/tree/constraints-3.0.6) for the API dependencies.
For standalone Asset tests on Airflow 3.0, run `airflow dags reserialize` in the isolated
example environment after migration and before `airflow dags test duckdb_quality`.

The `summary` task returns one row with the run ID and a total of 45. It needs no external data.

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
row = hook.get_first("SELECT count(*) FROM orders WHERE status = ?", ["open"])
```

The same `duckdb_conn_id` and `lock_timeout` options work on DuckDBOperator.
A positive timeout retries only database file lock acquisition for that many seconds.
It never replays SQL. Use a single-slot Airflow pool for writers on shared storage.
`DuckDBOperator` and `DuckDBPodOperator` default to a 48 KiB XCom payload budget.
The pod checks the exported file. The worker counts UTF-8 JSON bytes, including Airflow
type metadata, before committing. Custom serializers may add overhead.
Use `max_xcom_bytes=None` to
disable the budget and native serialization check. For exact decimals, UUIDs and binary
values, see [portable JSON results](docs/operations.md#choose-a-worker-result-format).

## Read and write batches

| Workflow | API |
| --- | --- |
| Iterate over bounded batches of tuples | [`get_batches`](docs/operations.md#process-rows-in-batches) |
| Preserve column types in Arrow batches | [`get_arrow_batches`](docs/operations.md#read-arrow-batches) |
| Apply a generator of bound parameter sets atomically | [`run_many`](docs/operations.md#write-batches-in-one-transaction) |
| Combine SQL statements with Python validation | [`transaction`](docs/operations.md#write-batches-in-one-transaction) |
| Send a file path and counts to another task | [`DuckDBExportOperator`](docs/export.md) |

## TaskFlow, checks and sensors

Run `airflow dags test duckdb_quality` with the quick start settings. The
[example](examples/local/quality.py) uses `@task.duckdb` to return a
[DuckDBQuery with bound values](docs/worker.md#bind-taskflow-values), passes result rows
to a `DuckDBCheckOperator` and publishes an Asset after the check. Checks require
exactly one row with every cell truthy. Enable `profile=True` to log numeric metrics and
attach them to outlet events when DuckDB returns a profile.

Use `airflow_duckdb.sensors.duckdb.DuckDBSensor` with one of `query` (truthy first cell),
`table` (plus optional `schema`) or `file_pattern` (glob). Each poke releases its connection.
Use `mode="reschedule"` for long waits. Set `min_files` for partitioned inputs or
`min_rows` for table loads. Enable [`wait_on_lock`](docs/worker.md#wait-for-a-producer)
to wait for a competing writer to finish.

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
Use [`result_mode="row"` or `"scalar"`](docs/operations.md#choose-a-result-shape) to require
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
| [Read Parquet](examples/example1) | `flights.parquet` | Five rows in XCom |
| [Monthly export](examples/example2) | `public_chauffeurs.csv` | One file per month and a count in XCom |
| [Resource limits](examples/example3) | Same CSV | Same export with explicit CPU and memory settings |
| [Dynamic mapping](examples/example4) | Same Parquet | A downstream task per flight using recorded air time |

Examples 2 and 3 write the same output path. Enable only one for a given bucket.
The monthly query overwrites that month's Parquet object on a retry.

The project also provides a Docker image with DuckDB CLI and some extensions to use it with Airflow.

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

Run the test suite without a Kubernetes cluster. CI installs the wheel, tests the
source archive and runs the example DAGs against a real Airflow metadata database.

```bash
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv build
```

CI pairs Airflow 3.0 and 3.1 with DuckDB 1.5, and Airflow 3.2, 3.3 and the
latest 3.x with DuckDB 2.x. See the [dependency notes](docs/operations.md#verify-a-shared-database-connection)
when running the DAGs on older Airflow versions.

To test the pod's S3 path locally, run `uv run --group storage pytest -q integration/test_s3_roundtrip.py`.
The test starts a temporary server on loopback, reads CSV, exports Parquet, and checks XCom
using the DuckDB CLI and packaged AWS extensions. It needs no cluster or AWS account.

## Build and test the pod image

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
See [the example SQL](examples/lakehouse/compare.sql) and run it against two temporary tables
created by independent writers with the following commands.

```bash
uv sync --python 3.13
uv pip install -r integration/lake-requirements.txt
.venv/bin/pytest -q integration/test_lakehouse.py
```

Pass `azure=AzureBlobConfig(account_name="examplestore")` for the Azure SDK credential
chain or add `secret_name` to supply Azure SDK environment variables. Use
`gcs=GCSConfig(secret_name="gcs-hmac")` with a dedicated Kubernetes Secret containing
`GCS_KEY_ID` and `GCS_SECRET` HMAC credentials. Both classes live in `airflow_duckdb.storage`.
Only reference Secrets in the task namespace. All keys in each Secret enter the pod
environment. The operator creates temporary DuckDB secrets for the current process.
Use paths like `az://reports/daily.parquet` and `gs://example-bucket/daily.parquet`.
