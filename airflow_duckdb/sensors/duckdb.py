"""Wait for a DuckDB query, table or file without retaining a connection between pokes."""

from __future__ import annotations

from airflow.sdk import BaseSensorOperator

from airflow_duckdb.hooks.duckdb import DuckDBHook, driver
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
        min_files: int = 1,
        min_file_bytes: int = 0,
        min_file_age_seconds: int = 0,
        min_rows: int = 0,
        wait_on_lock: bool = False,
        parameters=None,
        database: str | None = None,
        duckdb_conn_id: str | None = None,
        read_only: bool | None = None,
        lock_timeout: float = 0,
        **kwargs,
    ):
        super().__init__(**kwargs)
        if sum(value is not None for value in (query, table, file_pattern)) != 1:
            raise ValueError("Provide exactly one of query, table or file_pattern")
        if parameters is not None and query is None:
            raise ValueError("parameters require a query")
        if type(min_files) is not int or min_files < 1:
            raise ValueError("min_files must be a positive integer")
        if min_files != 1 and file_pattern is None:
            raise ValueError("min_files requires file_pattern")
        for name, value in (
            ("min_file_bytes", min_file_bytes),
            ("min_file_age_seconds", min_file_age_seconds),
        ):
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} must be a nonnegative integer")
            if value and file_pattern is None:
                raise ValueError(f"{name} requires file_pattern")
        self.min_file_bytes = min_file_bytes
        self.min_file_age_seconds = min_file_age_seconds
        if type(min_rows) is not int or min_rows < 0:
            raise ValueError("min_rows must be a nonnegative integer")
        if min_rows and table is None:
            raise ValueError("min_rows requires table")
        if type(wait_on_lock) is not bool:
            raise ValueError("wait_on_lock must be a boolean")
        self.min_rows = min_rows
        self.wait_on_lock = wait_on_lock
        self.min_files = min_files
        self.query = query
        self.table = table
        self.schema = schema
        self.file_pattern = file_pattern
        self.parameters = parameters
        self.database = database
        self.duckdb_conn_id = duckdb_conn_id
        self.read_only = False if read_only is None and table is None else read_only
        self.lock_timeout = lock_timeout

    def poke(self, context) -> bool:
        hook = DuckDBHook(
            self.duckdb_conn_id,
            database=self.database,
            read_only=self.read_only,
            lock_timeout=self.lock_timeout,
        )
        parameters: list | tuple | dict | None
        if self.table is not None:
            sql = (
                "SELECT EXISTS (FROM duckdb_tables() WHERE database_name = current_database() "
                "AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?))"
            )
            parameters = [self.schema, self.table]
        elif self.file_pattern is not None:
            if self.min_file_bytes or self.min_file_age_seconds:
                # Project only metadata. Count only paths meeting every active
                # filter and avoid requiring timestamps for a size-only check.
                filters = []
                parameters = [self.min_files, self.file_pattern]
                if self.min_file_bytes:
                    filters.append("size >= ?")
                    parameters.append(self.min_file_bytes)
                if self.min_file_age_seconds:
                    filters.append("epoch(current_timestamp) - epoch(last_modified) >= ?")
                    parameters.append(self.min_file_age_seconds)
                sql = (
                    "SELECT count(*) >= ? FROM (SELECT 1 FROM read_blob(?) WHERE "
                    + " AND ".join(filters)
                    + " LIMIT ?)"
                )
                parameters.append(self.min_files)
            else:
                sql = "SELECT count(*) >= ? FROM (FROM glob(?) LIMIT ?)"
                parameters = [self.min_files, self.file_pattern, self.min_files]
        else:
            if not isinstance(self.query, str) or not self.query.strip():
                raise ValueError("query must render to a non-empty SQL string")
            sql, parameters = self.query, self.parameters
        try:
            conn = hook.get_conn()
        except driver().IOException as exc:
            # Scope waits to connection acquisition. A missing query input or
            # an unsupported locking filesystem should still fail immediately.
            message = str(exc).lower()
            if "in read-only mode: database does not exist" in message:
                return False
            if (
                self.wait_on_lock
                and "could not set lock on file" in message
                and "conflicting lock" in message
            ):
                return False
            raise
        with conn:
            row = conn.execute(sql, parameters).fetchone()
            if self.table is not None and self.min_rows and row and row[0]:
                # Bound parameters cannot stand in for identifiers.
                # Quote each identifier independently, including embedded dots.
                target = ".".join('"' + name.replace('"', '""') + '"' for name in (self.schema, self.table))
                row = conn.execute(
                    f"SELECT count(*) >= ? FROM (FROM {target} LIMIT ?)", [self.min_rows, self.min_rows]
                ).fetchone()
            return bool(row and row[0])
