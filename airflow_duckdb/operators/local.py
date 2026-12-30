"""DuckDB execution inside the Airflow worker."""

from __future__ import annotations

from typing import Any

from airflow.sdk import BaseOperator


class DuckDBOperator(BaseOperator):
    """Run trusted SQL in a fresh DuckDB connection on the worker.

    Bind positional or named parameters to the final statement with DuckDB's
    native driver. Enable do_xcom_push to return a small list of row dictionaries.
    """

    template_fields = ("query", "database", "parameters", "config")
    template_ext = (".sql", ".sql.j2")
    template_fields_renderers = {"query": "sql", "parameters": "json", "config": "json"}

    def __init__(
        self,
        *,
        query: str,
        database: str = ":memory:",
        read_only: bool = False,
        parameters: dict[str, Any] | list[Any] | tuple[Any, ...] | None = None,
        config: dict[str, Any] | None = None,
        do_xcom_push: bool = False,
        max_xcom_rows: int = 1000,
        **kwargs,
    ):
        super().__init__(do_xcom_push=do_xcom_push, **kwargs)
        self.query = query
        self.database = database
        self.read_only = read_only
        self.parameters = parameters
        self.config = config
        self.max_xcom_rows = max_xcom_rows

    def execute(self, context) -> list[dict[str, Any]] | None:
        try:
            import duckdb
        except ModuleNotFoundError as exc:
            if exc.name != "duckdb":
                raise
            raise ModuleNotFoundError("Install airflow-duckdb[local] on the worker") from exc

        if type(self.max_xcom_rows) is not int or self.max_xcom_rows < 1:
            raise ValueError("max_xcom_rows must be a positive integer")
        if not isinstance(self.query, str) or not self.query.strip():
            raise ValueError("query must render to a non-empty SQL string")
        with duckdb.connect(self.database, read_only=self.read_only, config=self.config or {}) as conn:
            if not conn.extract_statements(self.query):
                raise ValueError("query must contain at least one SQL statement")
            conn.execute(self.query, self.parameters)
            if not self.do_xcom_push:
                return None

            columns = [column[0] for column in conn.description]
            if len(set(columns)) != len(columns):
                raise ValueError("Use unique column aliases for XCom results")
            rows = conn.fetchmany(self.max_xcom_rows + 1)
            if len(rows) > self.max_xcom_rows:
                raise ValueError("Result exceeds max_xcom_rows. Use LIMIT or COPY the result to a file.")
            return [dict(zip(columns, row, strict=True)) for row in rows]
