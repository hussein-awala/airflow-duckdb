"""Map DuckDB tasks over runtime partitions, then verify their combined result."""

from __future__ import annotations

from airflow.sdk import DAG, task
from airflow_duckdb.decorators.duckdb import DuckDBQuery
from airflow_duckdb.operators.check import DuckDBCheckOperator

with DAG("duckdb_mapped", schedule=None, catchup=False):

    @task
    def partitions():
        return [{"lo": start, "hi": start + 100} for start in range(0, 300, 100)]

    @task.duckdb()
    def summarize(lo, hi):
        return DuckDBQuery(
            "SELECT min(i) AS first_id, count(*) AS n, sum(i) AS subtotal FROM range($lo, $hi) t(i)",
            {"lo": lo, "hi": hi},
        )

    @task.duckdb()
    def combine(parts):
        # Each mapped instance returned a list containing one summary row.
        rows = [part[0] for part in parts]
        return DuckDBQuery(
            """
            SELECT count(DISTINCT p.first_id) AS partitions, sum(p.n) AS n, sum(p.subtotal) AS total
            FROM unnest($rows) t(p)
            """,
            {"rows": rows},
        )

    summaries = summarize.expand_kwargs(partitions())
    DuckDBCheckOperator(
        task_id="verify",
        query="""
            SELECT $rows[1].partitions = 3, $rows[1].n = 300, $rows[1].total = 44850
        """,
        parameters={"rows": combine(summaries)},
    )
