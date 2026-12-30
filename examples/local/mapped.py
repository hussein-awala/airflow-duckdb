"""Map DuckDB tasks over runtime partitions, then verify their combined result."""

from __future__ import annotations

from airflow.sdk import DAG, task
from airflow_duckdb.decorators.duckdb import DuckDBQuery
from airflow_duckdb.operators.check import DuckDBCheckOperator

with DAG("duckdb_mapped", schedule=None, catchup=False):

    @task
    def partitions():
        return [{"lo": start, "hi": start + 100} for start in range(0, 300, 100)]

    @task.duckdb(result_mode="row")
    def summarize(lo, hi):
        return DuckDBQuery(
            "SELECT min(i) AS first_id, count(*) AS n, sum(i) AS subtotal FROM range($lo, $hi) t(i)",
            {"lo": lo, "hi": hi},
        )

    @task.duckdb(result_mode="row")
    def combine(parts):
        rows = list(parts)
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
            SELECT $summary.partitions = 3, $summary.n = 300, $summary.total = 44850
        """,
        parameters={"summary": combine(summaries)},
    )
