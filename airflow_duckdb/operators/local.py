"""DuckDB execution inside the Airflow worker."""

from __future__ import annotations

import json
from base64 import b64encode
from datetime import date, time, timedelta
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from airflow.sdk import Asset, BaseOperator
from airflow.sdk.bases.xcom import BaseXCom

from airflow_duckdb.hooks.duckdb import DuckDBHook, driver
from airflow_duckdb.operators._templates import SQLTemplateMixin


def _json_value(value: Any) -> Any:
    """Convert nested DuckDB results to portable JSON values without rounding decimals."""
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, (Decimal, UUID, timedelta)):
        return str(value)
    if isinstance(value, bytes):
        return b64encode(value).decode("ascii")
    if isinstance(value, (tuple, list)):
        return [_json_value(item) for item in value]
    if isinstance(value, dict):
        if any(not isinstance(key, str) for key in value):
            raise ValueError("JSON results require string keys. Cast map keys to VARCHAR.")
        return {key: _json_value(item) for key, item in value.items()}
    return value


class DuckDBOperator(SQLTemplateMixin, BaseOperator):
    """Run trusted SQL in a fresh DuckDB connection on the worker.

    Bind positional or named parameters to the final statement with DuckDB's
    native driver. Enable do_xcom_push to return rows, one row or a scalar.
    """

    template_fields: tuple[str, ...] = ("query", "database", "parameters", "config", "duckdb_conn_id")
    template_fields_renderers = {"query": "sql", "parameters": "json", "config": "json"}

    def __init__(
        self,
        *,
        query: str,
        database: str | None = None,
        duckdb_conn_id: str | None = None,
        lock_timeout: float = 0,
        max_xcom_bytes: int | None = 48 * 1024,
        read_only: bool = False,
        transactional: bool = False,
        profile: bool = False,
        parameters: dict[str, Any] | list[Any] | tuple[Any, ...] | None = None,
        config: dict[str, Any] | None = None,
        do_xcom_push: bool = False,
        max_xcom_rows: int = 1000,
        result_mode: Literal["rows", "row", "scalar"] = "rows",
        xcom_format: Literal["native", "json"] = "native",
        **kwargs,
    ):
        super().__init__(do_xcom_push=do_xcom_push, **kwargs)
        self.query = query
        self.database = database
        self.duckdb_conn_id = duckdb_conn_id
        self.lock_timeout = lock_timeout
        self.max_xcom_bytes = max_xcom_bytes
        self.read_only = read_only
        self.transactional = transactional
        self.profile = profile
        self._connection = None
        self.parameters = parameters
        self.config = config
        self.max_xcom_rows = max_xcom_rows
        if xcom_format not in ("native", "json"):
            raise ValueError("xcom_format must be native or json")
        self.xcom_format = xcom_format
        if result_mode not in ("rows", "row", "scalar"):
            raise ValueError("result_mode must be rows, row or scalar")
        self.result_mode = result_mode

    def on_kill(self):
        """Interrupt an active DuckDB query on task cancellation."""
        if self._connection is not None:
            self._connection.interrupt()

    def get_hook(self):
        return DuckDBHook(
            self.duckdb_conn_id,
            database=self.database,
            read_only=self.read_only,
            config=self.config,
            lock_timeout=self.lock_timeout,
        )

    def execute(self, context):
        duckdb = driver()
        if self.max_xcom_bytes is not None and (
            type(self.max_xcom_bytes) is not int or self.max_xcom_bytes < 1
        ):
            raise ValueError("max_xcom_bytes must be a positive integer or None")
        if type(self.max_xcom_rows) is not int or self.max_xcom_rows < 1:
            raise ValueError("max_xcom_rows must be a positive integer")
        if not isinstance(self.query, str) or not self.query.strip():
            raise ValueError("query must render to a non-empty SQL string")
        with self.get_hook().get_conn() as conn:
            statements = conn.extract_statements(self.query)
            if not statements:
                raise ValueError("query must contain at least one SQL statement")
            if self.profile:
                conn.execute("SET enable_profiling='no_output'")
            if self.transactional:
                if any(stmt.type == duckdb.StatementType.TRANSACTION for stmt in statements):
                    raise ValueError("Remove explicit transaction statements when transactional=True")
                conn.begin()
            # Closing the connection rolls back an uncommitted transaction, including
            # when result validation fails after an otherwise successful script.
            self._connection = conn
            try:
                conn.execute(self.query, self.parameters)
                result = self._consume_result(conn)
                metrics = self._profile_metrics(conn) if self.profile else {}
                if self.transactional:
                    conn.commit()
                if metrics:
                    self.log.info("DuckDB query metrics %s", metrics)
                    if "outlet_events" in context:
                        for asset in self.outlets:
                            if isinstance(asset, Asset):
                                event = context["outlet_events"][asset]
                                event.extra = {**(event.extra or {}), "duckdb": metrics}
                return result
            finally:
                self._connection = None

    @staticmethod
    def _profile_metrics(conn) -> dict[str, int | float]:
        # DuckDB 2 groups metrics by category. Never emit raw profiles (SQL and paths).
        try:
            data = json.loads(conn.get_profiling_information())
        except (driver().Error, ValueError, TypeError):
            return {}
        if not isinstance(data, dict):
            return {}
        query = data.get("query", data)
        system = data.get("system", data)
        io = data.get("io", data)
        values = {
            "latency_seconds": query.get("total_time", query.get("latency")),
            "cpu_seconds": query.get("cpu_time"),
            "rows_scanned": query.get("total_rows_scanned", query.get("cumulative_rows_scanned")),
            "peak_memory_bytes": system.get("peak_buffer_memory", system.get("system_peak_buffer_memory")),
            "bytes_read": io.get("total_bytes_read"),
            "bytes_written": io.get("total_bytes_written"),
        }
        return {key: value for key, value in values.items() if isinstance(value, (int, float))}

    def _consume_result(self, conn):
        if not self.do_xcom_push:
            return None
        columns = [column[0] for column in conn.description]
        if len(set(columns)) != len(columns):
            raise ValueError("Use unique column aliases for XCom results")
        if self.result_mode != "rows":
            if self.result_mode == "scalar" and len(columns) != 1:
                raise ValueError("scalar results require exactly one column")
            row = conn.fetchone()
            if row is None or conn.fetchone() is not None:
                raise ValueError(f"{self.result_mode} results require exactly one row")
            item = row[0] if self.result_mode == "scalar" else dict(zip(columns, row, strict=True))
            result, _ = self._prepare_xcom(item, 0)
            return result
        rows: list[dict[str, Any]] = []
        size = 2  # JSON list brackets
        if self.max_xcom_bytes is not None and size > self.max_xcom_bytes:
            raise ValueError("Result exceeds max_xcom_bytes")
        while (row := conn.fetchone()) is not None:
            if len(rows) >= self.max_xcom_rows:
                raise ValueError("Result exceeds max_xcom_rows. Use LIMIT or COPY the result to a file.")
            item = dict(zip(columns, row, strict=True))
            item, size = self._prepare_xcom(item, size + (2 if rows else 0))
            rows.append(item)
        return rows

    def _prepare_xcom(self, item: Any, size: int) -> tuple[Any, int]:
        """Convert one result and check the cumulative payload before committing."""
        if self.xcom_format == "json":
            item = _json_value(item)
        if self.max_xcom_bytes is not None or self.xcom_format == "json":
            # Validate before commit. Measure the SDK representation, including
            # type metadata. Never invoke a custom backend here (it may write).
            try:
                encoded = BaseXCom.serialize_value(item)
                payload = json.dumps(encoded, ensure_ascii=False, allow_nan=False)
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError(
                    "Result cannot be serialized by Airflow. Try xcom_format='json', "
                    "cast unsupported values or export the result to a file."
                ) from exc
            size += len(payload.encode())
            if self.max_xcom_bytes is not None and size > self.max_xcom_bytes:
                raise ValueError("Result exceeds max_xcom_bytes. Use COPY to export large results.")
        return item, size
