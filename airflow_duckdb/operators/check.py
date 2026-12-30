"""Assertions for DuckDB query results."""

from __future__ import annotations

from airflow.exceptions import AirflowException

from airflow_duckdb.operators.local import DuckDBOperator


class DuckDBCheckOperator(DuckDBOperator):
    """Require one row of truthy values, optionally checking Boolean results and column names."""

    def __init__(
        self,
        *,
        query: str,
        strict_boolean: bool = False,
        expected_columns: list[str] | tuple[str, ...] | None = None,
        **kwargs,
    ):
        super().__init__(query=query, **kwargs)
        if type(strict_boolean) is not bool:
            raise ValueError("strict_boolean must be a boolean")
        if expected_columns is not None and (
            not isinstance(expected_columns, (list, tuple))
            or not expected_columns
            or any(not isinstance(name, str) or not name.strip() for name in expected_columns)
            or len(set(expected_columns)) != len(expected_columns)
        ):
            raise ValueError("expected_columns must be a non-empty list or tuple of unique column names")
        self.strict_boolean = strict_boolean
        self.expected_columns = expected_columns

    def _consume_result(self, conn):
        if self.expected_columns is not None:
            columns = [field[0] for field in conn.description]
            if columns != list(self.expected_columns):
                raise AirflowException("DuckDB check columns do not match expected_columns in order")
        row = conn.fetchone()
        if row is None or conn.fetchone() is not None:
            raise AirflowException("DuckDB check must return exactly one row")
        # Only expose names supplied by the DAG. DuckDB's automatic aliases
        # can contain expressions, bound values and paths.
        failed = [
            self.expected_columns[i] if self.expected_columns else str(i + 1)
            for i, value in enumerate(row)
            if (value is not True if self.strict_boolean else not value)
        ]
        if failed:
            message = (
                "DuckDB check expected BOOLEAN TRUE for columns "
                if self.strict_boolean
                else "DuckDB check failed for columns "
            )
            raise AirflowException(message + ", ".join(failed))
        if self.do_xcom_push and self.max_xcom_bytes is not None and self.max_xcom_bytes < len("true"):
            raise ValueError("Result exceeds max_xcom_bytes")
        return True if self.do_xcom_push else None
