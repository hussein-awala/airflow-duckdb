"""Publish an Airflow asset only after a DuckDB assertion passes."""

from __future__ import annotations

from airflow.sdk import DAG, Asset, task
from airflow_duckdb.operators.check import DuckDBCheckOperator

summary = Asset("duckdb://demo/summary")

with DAG("duckdb_quality", schedule=None, catchup=False):

    @task.duckdb(profile=True, xcom_format="json")
    def aggregate():
        return """
            SELECT sum(i) AS total, 123456789.123456789::DECIMAL(22,9) AS exact_amount,
                   from_hex('ff00') AS payload
            FROM range(10) t(i)
        """

    DuckDBCheckOperator(
        task_id="validate",
        query="""
            SELECT $rows[1].total = 45 AS correct_total,
                   $rows[1].exact_amount = '123456789.123456789' AS exact_decimal,
                   $rows[1].payload = '/wA=' AS correct_binary
        """,
        parameters={"rows": aggregate()},
        profile=True,
        outlets=[summary],
    )
