"""Assertions for DuckDB query results."""

from __future__ import annotations

from airflow.exceptions import AirflowException

from airflow_duckdb.operators.local import DuckDBOperator


class DuckDBCheckOperator(DuckDBOperator):
    """Require one row in which every column is truthy. NULL fails the check."""

    def _consume_result(self, conn):
        row = conn.fetchone()
        if row is None or conn.fetchone() is not None:
            raise AirflowException("DuckDB check must return exactly one row")
        failed = [str(i) for i, value in enumerate(row, start=1) if not value]
        if failed:
            raise AirflowException("DuckDB check failed for columns " + ", ".join(failed))
        return True if self.do_xcom_push else None
