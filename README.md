# Airflow DuckDB

[DuckDB](https://duckdb.org/) is an in-memory analytical database to run analytical queries on large data sets.

[Apache Airflow](https://airflow.apache.org/) is an open-source platform for developing, scheduling, and monitoring
batch-oriented workflows.

Apache Airflow is not an ETL tool, but more of a workflow scheduler that can be used to schedule and monitor ETL jobs.
Airflow users create DAGs to schedule Spark, Hive, Athena, Trino, BigQuery, and other ETL jobs to process their data.

By using DuckDB with Airflow, the users can run analytical queries on local or remote large data sets and store the
results without the need to use these ETL tools.

To use DuckDB with Airflow, the users can use the PythonOperator with the DuckDB Python library, the BashOperator with
the DuckDB CLI, or one of the available Airflow operators that support DuckDB (e.g.
[airflow-provider-duckdb](https://github.com/astronomer/airflow-provider-duckdb) developed by Astronomer). All of these
operators will be running in the worker pod and limited by its resources, for that reason, some users use the
Kubernetes Executor to run the tasks in a dedicated Kubernetes pod to request more resources when needed.

Setting up Kubernetes Executor could be a bit challenging for some users, especially maintaining the workers docker
image. This project provides an alternative solution to run DuckDB with Airflow using the KubernetesPodOperator.

## Run on an Airflow worker

Use `DuckDBOperator` for in-process execution without a Kubernetes cluster. Install the `local` extra
on the worker. From a checkout, run `pip install "apache-airflow==${AIRFLOW_VERSION}" ".[local]"`.
The native library is imported only during execution. Each task opens and closes its own connection.
The default database is in memory. Use a persistent path on shared storage for cross-worker access
and serialize writers.

```python
from airflow_duckdb.operators.local import DuckDBOperator

report = DuckDBOperator(
    task_id="daily_report",
    query="SELECT $day AS report_day, count(*) AS records FROM range(100)",
    parameters={"day": "{{ ds }}"},
    config={"threads": 2},
    do_xcom_push=True,
)
```

SQL files and Jinja templates work just as in the pod operator. Bind values with `?` and a list or
`$name` and a dictionary on the final statement. The default is no XCom. With XCom enabled, the
operator returns a list of dictionaries using the final result's column names. Give columns unique
aliases and use Airflow-serializable values. Results larger than `max_xcom_rows` (default 1,000)
raise an error to avoid silently returning partial data. Use LIMIT or export large results with COPY.

## Run in a Kubernetes pod

The developed operator is completely based on the KubernetesPodOperator, so it needs cncf-kubernetes provider to be
installed in the Airflow environment (preferably the latest version to profit from all the features).

### Install the package

The main branch targets Python 3.11+, Apache Airflow 3.x and the CNCF Kubernetes provider
10.25 through 12.x. Airflow 2 users should stay on their existing release. To try the unreleased code,
set `AIRFLOW_VERSION` to your installed Airflow version, then run

```bash
pip install "apache-airflow==${AIRFLOW_VERSION}" "airflow-duckdb @ git+https://github.com/hussein-awala/airflow-duckdb.git@main"
```

### Use the operator

The operators supports all the parameters of the KubernetesPodOperator, and it has some additional parameters to
simplify the usage of DuckDB.

Here is an example of how to use the operator:

```python
with DAG("duckdb_dag", ...) as dag:
    DuckDBPodOperator(
        task_id="duckdb_task",
        query="SELECT MAX(col1) AS maximum FROM READ_PARQUET('s3://my_bucket/data.parquet');",
        do_xcom_push=True,
        s3_fs_config=S3FSConfig(
            access_key_id="{{ conn.duckdb_s3.login }}",
            secret_access_key="{{ conn.duckdb_s3.password }}",
        ),
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "1", "memory": "8Gi"},
            limits={"cpu": "1", "memory": "8Gi"},
        ),
    )
```

## Features

The current version of the operator supports the following features:
- Running one or more DuckDB queries in a Kubernetes pod
- Configuring the pod resources (requests and limits) to run the queries
- Configuring the S3 credentials securely with a Kubernetes secret to read and write data from/to S3
(AWS S3, MinIO or GCS with S3 compatibility)
- Using Jinja templating to configure the query
- Loading the queries from a file
- Pushing the query result to XCom

The project also provides a Docker image with DuckDB CLI and some extensions to use it with Airflow.

## S3 and MinIO

Build the image from this checkout or supply a compatible DuckDB CLI with HTTPFS and AWS installed.
Set `image` explicitly until a matching image is published. The pod creates a temporary DuckDB S3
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

Run the test suite without a Kubernetes cluster. CI installs the wheel and exercises both Airflow 3.0
and the latest Airflow 3.x release.

```bash
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv build
```

## Build and test the pod image

```bash
docker build -t airflow-duckdb:test docker
bash docker/test.sh airflow-duckdb:test
```

The image runs the DuckDB 2.0.1 CLI as UID/GID 10001 with HTTPFS, AWS, Azure and Iceberg packaged
for offline use. The smoke test disables networking and checks credentials, JSON output and SQL failures.
Give this user write access to any mounted workspace, spill directory and XCom volume. For Kubernetes,
push your build to a registry accessible to your cluster and set `image=` to that immutable tag.
Publishing to GHCR remains a manual workflow.
