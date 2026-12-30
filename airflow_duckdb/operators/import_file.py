"""Transactional file ingestion using DuckDB's native readers."""

from __future__ import annotations

import glob
import re
from collections.abc import Sequence
from dataclasses import dataclass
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


@dataclass
class _Files:
    reader: str
    paths: str | list[str]
    rows: int | None
    versions: dict[Path, tuple[int, int, int, int]]


def _reader(path: Path) -> str:
    if path.suffix.lower() == ".gz" and path.with_suffix("").suffix.lower() != ".parquet":
        path = path.with_suffix("")
    reader = _READERS.get(path.suffix.lower())
    if reader is None:
        raise ValueError("source must end in .parquet, .csv, .json, .jsonl or .ndjson")
    return reader


def _check_export(path: Path, item: dict) -> tuple[int, int, int, int]:
    if "bytes" in item and (type(item["bytes"]) is not int or item["bytes"] < 0):
        raise ValueError("Export metadata requires a nonnegative bytes count")
    if "sha256" in item and (
        not isinstance(item["sha256"], str) or not re.fullmatch("[0-9a-f]{64}", item["sha256"])
    ):
        raise ValueError("Invalid export sha256 digest")
    version = file_version(path)
    if "bytes" in item and version[2] != item["bytes"]:
        raise AirflowException("Source size differs from the exported byte count")
    if "sha256" in item and file_sha256(path) != item["sha256"]:
        raise AirflowException("Source SHA-256 differs from the exported checksum")
    return version


def _resolve_files(source: object) -> _Files:
    if isinstance(source, str) and source.strip():
        return _Files(_reader(Path(source)), source, None, {})
    if isinstance(source, dict):
        source = [source]
    if not isinstance(source, Sequence) or isinstance(source, (str, bytes)) or not source:
        raise ValueError("source must be a path, pattern, export metadata or a non-empty sequence")
    metadata = isinstance(source[0], dict)
    rows = 0
    versions = {}
    paths = []
    seen = set()
    readers = set()
    for item in source:
        if isinstance(item, dict) != metadata:
            raise ValueError("Use either paths or export metadata throughout a source sequence")
        name = item.get("path") if isinstance(item, dict) else item
        if not isinstance(name, str) or not name.strip() or "://" in name:
            raise ValueError("A source sequence or export requires local file paths")
        path = Path(name)
        readers.add(_reader(path))
        key = path.resolve()
        if key in seen:
            raise ValueError("Duplicate file in source")
        seen.add(key)
        if isinstance(item, dict):
            count = item.get("rows")
            if type(count) is not int or count < 0:
                raise ValueError("Export metadata requires a nonnegative rows count")
            rows += count
            versions[path] = _check_export(path, item)
        paths.append(glob.escape(name))
    if len(readers) != 1:
        raise ValueError("All sources must use the same file format")
    return _Files(readers.pop(), paths, rows if metadata else None, versions)


class DuckDBImportOperator(BaseOperator):
    """Load a file, file pattern or DuckDBExportOperator output into a persistent table."""

    template_fields = ("source", "schema", "table", "database", "duckdb_conn_id", "config")
    template_fields_renderers = {"config": "json"}

    def __init__(
        self,
        *,
        source: str | dict[str, Any] | Sequence[str] | Sequence[dict[str, Any]],
        table: str,
        schema: str = "main",
        mode: Literal["create", "replace", "append", "refresh"] = "create",
        column_types: dict[str, str] | None = None,
        union_by_name: bool = False,
        filename_column: str | None = None,
        hive_partitioning: bool | None = None,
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
        self.union_by_name = union_by_name
        self.filename_column = filename_column
        self.hive_partitioning = hive_partitioning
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
        files = _resolve_files(self.source)
        reader = files.reader
        parameters: list[Any] = [files.paths]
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
        if type(self.union_by_name) is not bool:
            raise ValueError("union_by_name must be a boolean")
        if self.union_by_name:
            options += ", union_by_name=true"
        if self.filename_column is not None:
            if not isinstance(self.filename_column, str) or not self.filename_column.strip():
                raise ValueError("filename_column must be a non-empty column name")
            options += ", filename=?"
            parameters.append(self.filename_column)
        if self.hive_partitioning is not None:
            if type(self.hive_partitioning) is not bool:
                raise ValueError("hive_partitioning must be a boolean or None")
            options += ", hive_partitioning=?"
            parameters.append(self.hive_partitioning)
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
            if any(file_version(path) != version for path, version in files.versions.items()):
                raise AirflowException("Source file changed during import")
            if files.rows is not None and count != files.rows:
                raise AirflowException(f"Imported {count} rows, export reported {files.rows}")
            if count < self.min_rows or (self.max_rows is not None and count > self.max_rows):
                raise AirflowException(f"Imported {count} rows, outside the configured row limits")
        metadata = {"schema": self.schema, "table": self.table, "rows": count}
        for asset in self.outlets:
            if isinstance(asset, Asset) and "outlet_events" in context:
                event = context["outlet_events"][asset]
                event.extra = {**(event.extra or {}), "duckdb_import": metadata}
        return metadata if self.do_xcom_push else None
