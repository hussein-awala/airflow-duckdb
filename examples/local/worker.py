"""Run a parameterized DuckDB query on the worker with no external data."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import DAG
from airflow_duckdb.operators.local import DuckDBOperator

with DAG(
    "duckdb_worker",
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
) as dag:
    DuckDBOperator(
        task_id="summary",
        query="SELECT $run AS run_id, sum(i) AS total FROM range(10) AS t(i)",
        parameters={"run": "{{ run_id }}"},
        config={"threads": 2},
        do_xcom_push=True,
    )
