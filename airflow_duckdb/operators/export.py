"""Publish a single local file only after DuckDB completes the export."""

from __future__ import annotations

import os
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from airflow.exceptions import AirflowException
from airflow.sdk import Asset, BaseOperator

from airflow_duckdb.hooks.duckdb import DuckDBHook, driver
from airflow_duckdb.operators._templates import SQLTemplateMixin
from airflow_duckdb.sql import _last_statement, literal

_FORMATS = {
    ".parquet": "FORMAT PARQUET",
    ".csv": "FORMAT CSV, HEADER true",
    ".json": "FORMAT JSON, ARRAY true",
}


class DuckDBExportOperator(SQLTemplateMixin, BaseOperator):
    """Export a single SELECT to a local or mounted filesystem and return file metadata."""

    template_fields = ("query", "destination", "database", "parameters", "config", "duckdb_conn_id")
    template_fields_renderers = {"query": "sql", "parameters": "json", "config": "json"}

    def __init__(
        self,
        *,
        query: str,
        destination: str,
        overwrite: bool = False,
        min_rows: int = 0,
        database: str | None = None,
        duckdb_conn_id: str | None = None,
        read_only: bool = False,
        config: dict[str, Any] | None = None,
        lock_timeout: float = 0,
        parameters: dict[str, Any] | list[Any] | tuple[Any, ...] | None = None,
        do_xcom_push: bool = True,
        **kwargs,
    ):
        super().__init__(do_xcom_push=do_xcom_push, **kwargs)
        self.query = query
        self.destination = destination
        self.overwrite = overwrite
        self.min_rows = min_rows
        self.database = database
        self.duckdb_conn_id = duckdb_conn_id
        self.read_only = read_only
        self.config = config
        self.lock_timeout = lock_timeout
        self.parameters = parameters
        self._connection = None

    def on_kill(self):
        if self._connection is not None:
            self._connection.interrupt()

    def execute(self, context):
        if not isinstance(self.destination, str) or "://" in self.destination:
            raise ValueError("destination must be a local filesystem path")
        path = Path(self.destination).absolute()
        options = _FORMATS.get(path.suffix.lower())
        if options is None:
            raise ValueError("destination must end in .parquet, .csv or .json")
        if type(self.overwrite) is not bool:
            raise ValueError("overwrite must be a boolean")
        if type(self.min_rows) is not int or self.min_rows < 0:
            raise ValueError("min_rows must be a nonnegative integer")
        if not self.overwrite and path.exists():
            raise FileExistsError(path)
        if not isinstance(self.query, str) or not self.query.strip():
            raise ValueError("query must render to a non-empty SQL string")
        hook = DuckDBHook(
            self.duckdb_conn_id,
            database=self.database,
            read_only=self.read_only,
            config=self.config,
            lock_timeout=self.lock_timeout,
        )
        # Stage on the destination filesystem. A unique subdirectory keeps partial
        # files out of the final name and out of a consumer's *.parquet glob.
        with TemporaryDirectory(dir=path.parent, prefix=".duckdb-") as directory:
            staged = Path(directory) / "result.tmp"
            with hook.get_conn() as conn:
                statements = conn.extract_statements(self.query)
                if len(statements) != 1 or statements[0].type != driver().StatementType.SELECT:
                    raise ValueError("Export requires exactly one SELECT query")
                if path.exists():
                    databases = conn.execute("SELECT path FROM duckdb_databases() WHERE path IS NOT NULL")
                    if any(Path(name).resolve() == path.resolve() for (name,) in databases.fetchall()):
                        raise ValueError("destination cannot replace the source database")
                start, end, _ = _last_statement(self.query)
                sql = f"COPY ({self.query[start:end]}) TO {literal(str(staged))} ({options})"
                self._connection = conn
                try:
                    count = conn.execute(sql, self.parameters).fetchone()[0]
                finally:
                    self._connection = None
            if count < self.min_rows:
                raise AirflowException(f"Export produced {count} rows, expected at least {self.min_rows}")
            metadata = {"path": str(path), "rows": count, "bytes": staged.stat().st_size}
            if self.overwrite:
                os.replace(staged, path)
            else:
                # A concurrent publisher can win after our initial existence check.
                os.link(staged, path)
        for asset in self.outlets:
            if isinstance(asset, Asset) and "outlet_events" in context:
                event = context["outlet_events"][asset]
                event.extra = {**(event.extra or {}), "duckdb_export": metadata}
        return metadata if self.do_xcom_push else None
