"""Publish a single local file only after DuckDB completes the export."""

from __future__ import annotations

import os
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from airflow.exceptions import AirflowException
from airflow.sdk import Asset, BaseOperator

from airflow_duckdb.hooks.duckdb import DuckDBHook, driver
from airflow_duckdb.operators._files import file_sha256, validate_csv
from airflow_duckdb.operators._templates import SQLTemplateMixin
from airflow_duckdb.sql import _last_statement, literal

_FORMATS = {
    ".parquet": "FORMAT PARQUET",
    ".csv": "FORMAT CSV",
    ".json": "FORMAT JSON, ARRAY true",
    ".jsonl": "FORMAT JSON, ARRAY false",
    ".ndjson": "FORMAT JSON, ARRAY false",
}


def _copy_options(
    path: Path, parquet_compression: str | None, delimiter: str | None, header: bool | None, null: str | None
) -> str:
    gzip = path.suffix.lower() == ".gz"
    ext = path.with_suffix("").suffix.lower() if gzip else path.suffix.lower()
    if ext not in _FORMATS or (gzip and ext == ".parquet"):
        raise ValueError(
            "destination must be Parquet, CSV, JSON or JSON Lines. Only text formats support .gz"
        )
    validate_csv(ext == ".csv", delimiter, header, null)
    options = _FORMATS[ext]
    if ext == ".csv":
        options += ", HEADER false" if header is False else ", HEADER true"
        if delimiter is not None:
            options += f", DELIMITER {literal(delimiter)}"
        if null is not None:
            options += f", NULL {literal(null)}"
    if parquet_compression is not None:
        if ext != ".parquet" or parquet_compression not in ("snappy", "zstd", "gzip", "uncompressed"):
            raise ValueError("parquet_compression requires .parquet and snappy, zstd, gzip or uncompressed")
        options += f", COMPRESSION {parquet_compression}"
    if gzip:
        options += ", COMPRESSION gzip"
    return options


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
        checksum: bool = False,
        min_rows: int = 0,
        max_rows: int | None = None,
        max_bytes: int | None = None,
        parquet_compression: str | None = None,
        csv_delimiter: str | None = None,
        csv_header: bool | None = None,
        csv_null: str | None = None,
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
        self.checksum = checksum
        self.min_rows = min_rows
        self.max_rows = max_rows
        self.max_bytes = max_bytes
        self.parquet_compression = parquet_compression
        self.csv_delimiter = csv_delimiter
        self.csv_header = csv_header
        self.csv_null = csv_null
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
        options = _copy_options(
            path, self.parquet_compression, self.csv_delimiter, self.csv_header, self.csv_null
        )
        if type(self.checksum) is not bool:
            raise ValueError("checksum must be a boolean")
        if type(self.overwrite) is not bool:
            raise ValueError("overwrite must be a boolean")
        if type(self.min_rows) is not int or self.min_rows < 0:
            raise ValueError("min_rows must be a nonnegative integer")
        if self.max_rows is not None and (type(self.max_rows) is not int or self.max_rows < self.min_rows):
            raise ValueError("max_rows must be an integer at least as large as min_rows")
        if self.max_bytes is not None and (type(self.max_bytes) is not int or self.max_bytes < 1):
            raise ValueError("max_bytes must be a positive integer")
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
            if self.max_rows is not None and count > self.max_rows:
                raise AirflowException(f"Export produced {count} rows, expected at most {self.max_rows}")
            size = staged.stat().st_size
            if self.max_bytes is not None and size > self.max_bytes:
                raise AirflowException(f"Export produced {size} bytes, expected at most {self.max_bytes}")
            metadata = {"path": str(path), "rows": count, "bytes": size}
            if self.checksum:
                metadata["sha256"] = file_sha256(staged)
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
