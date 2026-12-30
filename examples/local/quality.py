"""Publish an Airflow asset only after a DuckDB assertion passes."""

from __future__ import annotations

from airflow.sdk import DAG, Asset
from airflow_duckdb.decorators.duckdb import duckdb_task
from airflow_duckdb.operators.check import DuckDBCheckOperator

summary = Asset("duckdb://demo/summary")

with DAG("duckdb_quality", schedule=None, catchup=False):

    @duckdb_task(profile=True)
    def aggregate():
        return "SELECT sum(i) AS total FROM range(10) t(i)"

    DuckDBCheckOperator(
        task_id="validate",
        query="SELECT $rows[1].total = 45 AS correct_total",
        parameters={"rows": aggregate()},
        profile=True,
        outlets=[summary],
    )
