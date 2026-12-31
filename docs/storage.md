# Storage and pods

## Query two snapshots

The `storage` group includes the DuckDB CLI and its extensions, Moto for
loopback S3 tests, and independent writers for Delta Lake and Iceberg.
Run the integration suite from the repository root.

```bash
uv run --locked --python 3.13 --group storage pytest -q integration
```

The tests create a loopback S3 server, read CSV and write Parquet, then check local
Delta and Iceberg snapshots. They also check temporary Azure and GCS secrets with
stand-in credentials. No cloud accounts are needed.

[The sample SQL](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/lakehouse/compare.sql)
uses a Delta directory and the full Iceberg metadata JSON location. The fixture writes
two records per format and verifies that both sums are 42. For an existing dataset,
provide trusted `delta_dir` and `iceberg_metadata` template parameters visible inside
the pod, and pass `extensions=("delta", "iceberg")`.

## Launch a pod

The pod operator defaults to the upstream DuckDB 2.0.1 image pinned by digest.
The project image packages extensions for offline use. It uses Python 3.15
to install the CLI inside the image. Your Airflow worker runs separately.
The smoke test checks the image without network access.

```bash
docker build -t airflow-duckdb:local docker
bash docker/test.sh airflow-duckdb:local
```

Load that image into your development cluster or use a registry digest. With a
configured Kubernetes connection and the image on the node, add this task to a DAG.

```python
from airflow_duckdb.operators.duckdb import DuckDBPodOperator

total = DuckDBPodOperator(
    task_id="total",
    image="airflow-duckdb:local",
    image_pull_policy="IfNotPresent",
    query="SELECT sum(i) AS total FROM range(10) t(i)",
    threads=2,
    memory_limit="512MB",
    do_xcom_push=True,
)
```

Kubernetes XCom requires a sidecar. See the [Kind test guide](https://github.com/hussein-awala/airflow-duckdb/blob/main/cluster_tests/README.md)
for retry, cancellation and credential cleanup tests.

## Storage credentials

| Path | Operator setting | Pod credentials |
| --- | --- | --- |
| `s3://bucket/data.parquet` | `s3_fs_config=S3FSConfig()` | AWS SDK chain or `secret_name` |
| `az://reports/data.parquet` | `azure=AzureBlobConfig(account_name="examplestore")` | Azure SDK chain or `secret_name` |
| `gs://bucket/data.parquet` | `gcs=GCSConfig(secret_name="gcs-hmac")` | HMAC keys `GCS_KEY_ID` and `GCS_SECRET` |

Import `S3FSConfig` from `airflow_duckdb.s3` and the other configurations from
`airflow_duckdb.storage`. Use dedicated Kubernetes Secrets in the task namespace.
Every key enters the pod environment. Keep credential values out of SQL and DAG source.
