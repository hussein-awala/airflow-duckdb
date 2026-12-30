"""Transactional file ingestion using DuckDB's native readers."""

from __future__ import annotations

import glob
import re
from pathlib import Path
from typing import Any, Literal

from airflow.exceptions import AirflowException
from airflow.sdk import Asset, BaseOperator

from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators._files import file_sha256, file_version, validate_csv

_READERS = {
    ".parquet": "read_parquet",
    ".csv": "read_csv",
    ".json": "read_json",
    ".jsonl": "read_ndjson",
    ".ndjson": "read_ndjson",
}


def _identifier(name: str) -> str:
    if not isinstance(name, str) or not name.strip():
        raise ValueError("schema and table must be non-empty identifiers")
    return '"' + name.replace('"', '""') + '"'


class DuckDBImportOperator(BaseOperator):
    """Load a file, file pattern or DuckDBExportOperator output into a persistent table."""

    template_fields = ("source", "schema", "table", "database", "duckdb_conn_id", "config")
    template_fields_renderers = {"config": "json"}

    def __init__(
        self,
        *,
        source: str | dict[str, Any],
        table: str,
        schema: str = "main",
        mode: Literal["create", "replace", "append", "refresh"] = "create",
        column_types: dict[str, str] | None = None,
        min_rows: int = 0,
        max_rows: int | None = None,
        csv_delimiter: str | None = None,
        csv_header: bool | None = None,
        csv_null: str | None = None,
        database: str | None = None,
        duckdb_conn_id: str | None = None,
        config: dict[str, Any] | None = None,
        lock_timeout: float = 0,
        do_xcom_push: bool = True,
        **kwargs,
    ):
        super().__init__(do_xcom_push=do_xcom_push, **kwargs)
        self.source = source
        self.schema = schema
        self.table = table
        self.mode = mode
        self.column_types = column_types
        self.min_rows = min_rows
        self.max_rows = max_rows
        self.csv_delimiter = csv_delimiter
        self.csv_header = csv_header
        self.csv_null = csv_null
        self.database = database
        self.duckdb_conn_id = duckdb_conn_id
        self.config = config
        self.lock_timeout = lock_timeout
        self._connection = None

    def on_kill(self):
        if self._connection is not None:
            self._connection.interrupt()

    def execute(self, context):
        source: object = self.source
        expected = None
        version = None
        if isinstance(source, dict):
            expected = source.get("rows")
            if type(expected) is not int or expected < 0:
                raise ValueError("Export metadata requires a nonnegative rows count")
            source = source.get("path")
        if not isinstance(source, str) or not source.strip():
            raise ValueError("source must be a path, pattern or export metadata")
        path = Path(source)
        if isinstance(self.source, dict):
            if "://" in source:
                raise ValueError("Export metadata requires a local file")
            if "bytes" in self.source:
                size = self.source["bytes"]
                if type(size) is not int or size < 0:
                    raise ValueError("Export metadata requires a nonnegative bytes count")
            if "sha256" in self.source:
                digest = self.source["sha256"]
                if not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest):
                    raise ValueError("Invalid export sha256 digest")
            version = file_version(path)
            if "bytes" in self.source and version[2] != self.source["bytes"]:
                raise AirflowException("Source size differs from the exported byte count")
            if "sha256" in self.source and file_sha256(path) != self.source["sha256"]:
                raise AirflowException("Source SHA-256 differs from the exported checksum")
            # An export identifies one literal file. Only plain string sources are globs.
            source = glob.escape(source)
        if path.suffix.lower() == ".gz" and path.with_suffix("").suffix.lower() != ".parquet":
            path = path.with_suffix("")
        reader = _READERS.get(path.suffix.lower())
        if reader is None:
            raise ValueError("source must end in .parquet, .csv, .json, .jsonl or .ndjson")
        parameters: list[Any] = [source]
        options = ""
        validate_csv(reader == "read_csv", self.csv_delimiter, self.csv_header, self.csv_null)
        if self.csv_header is False and self.column_types is not None:
            raise ValueError("Named column_types require a CSV header")
        if self.csv_header is not None or (reader == "read_csv" and self.column_types is not None):
            options += ", header=false" if self.csv_header is False else ", header=true"
        if self.csv_delimiter is not None:
            options += ", delim=?"
            parameters.append(self.csv_delimiter)
        if self.csv_null is not None:
            # DuckDB quotes real string values that match the exported NULL marker.
            options += ", nullstr=?, allow_quoted_nulls=false"
            parameters.append(self.csv_null)
        if self.column_types is not None:
            if reader == "read_parquet":
                raise ValueError("column_types is for CSV and JSON. Parquet already contains a schema.")
            if (
                not isinstance(self.column_types, dict)
                or not self.column_types
                or any(
                    not isinstance(value, str) or not value.strip()
                    for pair in self.column_types.items()
                    for value in pair
                )
            ):
                raise ValueError("column_types requires a non-empty mapping of column names to type names")
            # CSV overrides are keyed by the header, even when columns are reordered.
            # JSON needs a complete projection, including for an empty array.
            options += ", types=?" if reader == "read_csv" else ", columns=?"
            parameters.append(self.column_types)
        if type(self.min_rows) is not int or self.min_rows < 0:
            raise ValueError("min_rows must be a nonnegative integer")
        if self.max_rows is not None and (type(self.max_rows) is not int or self.max_rows < self.min_rows):
            raise ValueError("max_rows must be an integer at least as large as min_rows")
        if not self.database and not self.duckdb_conn_id:
            raise ValueError("Specify a persistent database or duckdb_conn_id")
        target = f"{_identifier(self.schema)}.{_identifier(self.table)}"
        if self.mode not in ("create", "replace", "append", "refresh"):
            raise ValueError("mode must be create, replace, append or refresh")
        hook = DuckDBHook(
            self.duckdb_conn_id, database=self.database, config=self.config, lock_timeout=self.lock_timeout
        )
        with hook.transaction() as conn:
            catalog, db_path, db_type = conn.execute(
                "SELECT database_name, path, type FROM duckdb_databases() "
                "WHERE database_name = current_database()"
            ).fetchone()
            if db_type == "duckdb" and not db_path:
                raise ValueError("Import requires a persistent database")
            target = f"{_identifier(catalog)}.{target}"
            command = {
                "create": f"CREATE TABLE {target} AS",
                "replace": f"CREATE OR REPLACE TABLE {target} AS",
                "append": f"INSERT INTO {target} BY NAME",
                "refresh": f"INSERT INTO {target} BY NAME",
            }[self.mode]
            self._connection = conn
            try:
                if self.mode == "refresh":
                    conn.execute(f"DELETE FROM {target}")
                count = conn.execute(f"{command} SELECT * FROM {reader}(?{options})", parameters).fetchone()[
                    0
                ]
            finally:
                self._connection = None
            if isinstance(self.source, dict) and file_version(Path(self.source["path"])) != version:
                raise AirflowException("Source file changed during import")
            if expected is not None and count != expected:
                raise AirflowException(f"Imported {count} rows, export reported {expected}")
            if count < self.min_rows or (self.max_rows is not None and count > self.max_rows):
                raise AirflowException(f"Imported {count} rows, outside the configured row limits")
        metadata = {"schema": self.schema, "table": self.table, "rows": count}
        for asset in self.outlets:
            if isinstance(asset, Asset) and "outlet_events" in context:
                event = context["outlet_events"][asset]
                event.extra = {**(event.extra or {}), "duckdb_import": metadata}
        return metadata if self.do_xcom_push else None
