"""Wait for a DuckDB query, table or file without retaining a connection between pokes."""

from __future__ import annotations

from airflow.sdk import BaseSensorOperator

from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators._templates import SQLTemplateMixin


class DuckDBSensor(SQLTemplateMixin, BaseSensorOperator):
    """Wait for a truthy first cell, a table in a schema or a matching file glob."""

    template_fields = ("query", "table", "schema", "file_pattern", "database", "duckdb_conn_id", "parameters")

    def __init__(
        self,
        *,
        query: str | None = None,
        table: str | None = None,
        schema: str = "main",
        file_pattern: str | None = None,
        parameters=None,
        database: str | None = None,
        duckdb_conn_id: str | None = None,
        read_only: bool = False,
        lock_timeout: float = 0,
        **kwargs,
    ):
        super().__init__(**kwargs)
        if sum(value is not None for value in (query, table, file_pattern)) != 1:
            raise ValueError("Provide exactly one of query, table or file_pattern")
        if parameters is not None and query is None:
            raise ValueError("parameters require a query")
        self.query = query
        self.table = table
        self.schema = schema
        self.file_pattern = file_pattern
        self.parameters = parameters
        self.database = database
        self.duckdb_conn_id = duckdb_conn_id
        self.read_only = read_only
        self.lock_timeout = lock_timeout

    def poke(self, context) -> bool:
        hook = DuckDBHook(
            self.duckdb_conn_id,
            database=self.database,
            read_only=self.read_only,
            lock_timeout=self.lock_timeout,
        )
        if self.table is not None:
            row = hook.get_first(
                "SELECT EXISTS (FROM duckdb_tables() WHERE schema_name = ? AND table_name = ?)",
                [self.schema, self.table],
            )
        elif self.file_pattern is not None:
            row = hook.get_first("SELECT EXISTS (FROM glob(?))", [self.file_pattern])
        else:
            if not isinstance(self.query, str) or not self.query.strip():
                raise ValueError("query must render to a non-empty SQL string")
            row = hook.get_first(self.query, self.parameters)
        return bool(row and row[0])
