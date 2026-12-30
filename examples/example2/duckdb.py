"""Export the previous month's expired licenses to one Parquet file and return the count."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG
from airflow_duckdb.operators.duckdb import DuckDBPodOperator, S3FSConfig

with DAG(
    "duckdb_example2",
    start_date=datetime(2024, 2, 1, tzinfo=UTC),
    schedule="@monthly",
    catchup=False,
) as dag:
    DuckDBPodOperator(
        task_id="duckdb_task",
        image="{{ var.value.duckdb_image }}",
        query="expired_licenses.sql",
        do_xcom_push=True,
        s3_fs_config=S3FSConfig(
            endpoint="minio.default.svc.cluster.local:443",
            access_key_id="{{ conn.duckdb_s3.login }}",
            secret_access_key="{{ conn.duckdb_s3.password }}",
        ),
    )
