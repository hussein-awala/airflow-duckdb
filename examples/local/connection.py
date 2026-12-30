"""Use AIRFLOW_CONN_DUCKDB_DEMO to share a dedicated demo file between tasks."""

from __future__ import annotations

from airflow.sdk import DAG
from airflow_duckdb.operators.check import DuckDBCheckOperator
from airflow_duckdb.operators.local import DuckDBOperator
from airflow_duckdb.sensors.duckdb import DuckDBSensor

with DAG("duckdb_connection", schedule=None, catchup=False) as dag:
    load = DuckDBOperator(
        task_id="load",
        duckdb_conn_id="duckdb_demo",
        transactional=True,
        query="""
            CREATE TABLE IF NOT EXISTS airflow_demo_orders (id INTEGER PRIMARY KEY, amount INTEGER);
            INSERT INTO airflow_demo_orders VALUES (1, $a), (2, $b)
            ON CONFLICT (id) DO UPDATE SET amount = excluded.amount
        """,
        parameters={"a": 13, "b": 32},
    )
    ready = DuckDBSensor(
        task_id="ready",
        duckdb_conn_id="duckdb_demo",
        table="airflow_demo_orders",
        min_rows=2,
        wait_on_lock=True,
        poke_interval=1,
        timeout=30,
    )
    verify = DuckDBCheckOperator(
        task_id="verify",
        duckdb_conn_id="duckdb_demo",
        read_only=True,
        query="""
            SELECT count(*) = 2, sum(amount) = 45, current_setting('threads') = 2
            FROM airflow_demo_orders
        """,
    )
    load >> ready >> verify
