"""Airflow connection handling for local DuckDB files and MotherDuck."""

from __future__ import annotations

import math
import os
import time
from contextlib import contextmanager
from itertools import islice
from typing import TYPE_CHECKING
from urllib.parse import quote

from airflow_duckdb.provider import connection_fields

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from duckdb import DuckDBPyConnection
    from pyarrow import RecordBatchReader

try:
    from airflow.sdk import BaseHook
except ImportError:  # Airflow 3.0
    from airflow.hooks.base import BaseHook


def driver():
    """Import the optional Python driver only at execution time."""
    try:
        import duckdb
    except ModuleNotFoundError as exc:
        if exc.name != "duckdb":
            raise
        raise ModuleNotFoundError("Install airflow-duckdb[local] on the worker") from exc
    return duckdb


class DuckDBHook(BaseHook):
    """Open one connection per call. The caller owns and must close the connection."""

    conn_name_attr = "duckdb_conn_id"
    default_conn_name = "duckdb_default"
    conn_type = "duckdb"
    hook_name = "DuckDB"

    @staticmethod
    def get_ui_field_behaviour():
        """Provide the same form to Airflow versions using hook-based discovery."""
        fields = connection_fields()
        fields["hidden_fields"] = fields.pop("hidden-fields")
        return fields

    def __init__(
        self,
        duckdb_conn_id: str | None = None,
        *,
        database: str | None = None,
        read_only: bool | None = False,
        config: dict | None = None,
        lock_timeout: float = 0,
    ):
        super().__init__()
        self.duckdb_conn_id = duckdb_conn_id
        self.database = database
        self.read_only = read_only
        self.config = config or {}
        self.lock_timeout = lock_timeout

    def get_conn(self, *, probe: bool = False):
        """Open a fresh connection. Probes must never create a missing database file."""
        duckdb = driver()
        if not math.isfinite(self.lock_timeout) or self.lock_timeout < 0:
            raise ValueError("lock_timeout must be finite and nonnegative")
        database = self.database
        config = {}
        password = None
        if self.duckdb_conn_id:
            connection = self.get_connection(self.duckdb_conn_id)
            if connection.conn_type != self.conn_type:
                raise ValueError("Expected an Airflow connection of type duckdb")
            extra = connection.extra_dejson
            database = database or extra.get("database") or connection.host
            config = extra.get("config", {})
            if not isinstance(config, dict):
                raise ValueError("DuckDB connection extra.config must be an object")
            if not database:
                raise ValueError("Set the DuckDB connection host or extra.database")
            password = connection.password
        database = os.fspath(database or ":memory:")
        # A file probe and an automatic table sensor both need a non-creating open.
        read_only = self.read_only
        file_backed = not database.startswith((":memory:", "md:"))
        if read_only is None or (probe and file_backed):
            read_only = file_backed
        config = {**config, **self.config}
        if read_only:
            # DuckDB applies config after the read_only argument. A conflicting
            # setting in the Airflow connection must not reopen a writer.
            config = {key: value for key, value in config.items() if key.lower() != "access_mode"}
        if database.startswith("md:"):
            if "?" in database or "motherduck_token" in config:
                raise ValueError("Use the Airflow connection password for MotherDuck authentication")
            if password:
                database += "?motherduck_token=" + quote(password, safe="")
            elif not os.getenv("motherduck_token"):
                raise ValueError("Set a MotherDuck connection password or motherduck_token")
            try:
                return duckdb.connect(database, read_only=read_only, config=config)
            except duckdb.Error:
                # The driver error may include the full connection URI.
                raise RuntimeError(
                    "MotherDuck connection failed. Check credentials and connectivity."
                ) from None
        if password:
            raise ValueError("A connection password is only supported for md: databases")
        deadline = time.monotonic() + self.lock_timeout
        while True:
            try:
                return duckdb.connect(database, read_only=read_only, config=config)
            except duckdb.IOException as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or "could not set lock" not in str(exc).lower():
                    raise
                time.sleep(min(remaining, 0.1))

    def get_first(self, sql: str, parameters=None):
        """Return the first row or None without retaining a file lock."""
        with self.get_conn() as conn:
            return conn.execute(sql, parameters).fetchone()

    def get_scalar(self, sql: str, parameters=None):
        """Require one SELECT returning exactly one cell. Preserve SQL NULL as None."""
        with self.get_conn() as conn:
            statements = conn.extract_statements(sql)
            if len(statements) != 1 or statements[0].type != driver().StatementType.SELECT:
                raise ValueError("get_scalar requires exactly one SELECT query")
            cursor = conn.execute(sql, parameters)
            rows = cursor.fetchmany(2)
            if len(rows) != 1 or len(rows[0]) != 1:
                raise ValueError("get_scalar requires exactly one row and one column")
            return rows[0][0]

    def table_exists(self, table: str, *, schema: str = "main") -> bool:
        """Check the current catalog for a physical table, excluding views."""
        return self.get_scalar(
            "SELECT EXISTS (FROM duckdb_tables() WHERE database_name = current_database() "
            "AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?))",
            [schema, table],
        )

    def get_columns(self, table: str, *, schema: str = "main") -> dict[str, str]:
        """Return ordered names and types for a table or view, or {} if absent."""
        return dict(
            self.get_records(
                "SELECT column_name, data_type FROM duckdb_columns() "
                "WHERE database_name = current_database() "
                "AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?) ORDER BY column_index",
                [schema, table],
            )
        )

    @contextmanager
    def get_dict_batches(
        self, sql: str, parameters=None, *, batch_size: int = 1000
    ) -> Iterator[Iterator[list[dict]]]:
        """Stream named rows, rejecting duplicate column names before yielding any batch."""
        if type(batch_size) is not int or batch_size < 1:
            raise ValueError("batch_size must be a positive integer")
        with self.get_conn() as conn:
            cursor = conn.execute(sql, parameters)
            names = [field[0] for field in cursor.description]
            if len(set(names)) != len(names):
                raise ValueError("get_dict_batches requires unique column names. Use SQL aliases.")
            batches = iter(lambda: cursor.fetchmany(batch_size), [])
            yield ([dict(zip(names, row, strict=True)) for row in batch] for batch in batches)

    @contextmanager
    def get_batches(
        self, sql: str, parameters=None, *, batch_size: int = 1000
    ) -> Iterator[Iterator[list[tuple]]]:
        """Yield an iterator of row batches and close the connection on context exit."""
        if type(batch_size) is not int or batch_size < 1:
            raise ValueError("batch_size must be a positive integer")
        with self.get_conn() as conn:
            cursor = conn.execute(sql, parameters)
            yield iter(lambda: cursor.fetchmany(batch_size), [])

    @contextmanager
    def get_arrow_batches(
        self, sql: str, parameters=None, *, batch_size: int = 65536
    ) -> Iterator[RecordBatchReader]:
        """Yield a PyArrow RecordBatchReader for a single SELECT, tied to this context."""
        if type(batch_size) is not int or batch_size < 1:
            raise ValueError("batch_size must be a positive integer")
        try:
            import pyarrow  # noqa: F401
        except ModuleNotFoundError as exc:
            if exc.name != "pyarrow":
                raise
            raise ModuleNotFoundError("Install airflow-duckdb[local,arrow] on the worker") from exc
        with self.get_conn() as conn:
            statements = conn.extract_statements(sql)
            if len(statements) != 1 or statements[0].type != driver().StatementType.SELECT:
                raise ValueError("Arrow batches require exactly one SELECT query")
            relation = conn.sql(sql, params=parameters)
            with relation.to_arrow_reader(batch_size) as reader:
                yield reader

    def get_records(self, sql: str, parameters=None) -> list[tuple]:
        """Return all rows as tuples. Use get_batches for large results."""
        with self.get_conn() as conn:
            return conn.execute(sql, parameters).fetchall()

    def run(self, sql: str, parameters=None) -> None:
        """Execute trusted SQL with optional bound values."""
        with self.get_conn() as conn:
            conn.execute(sql, parameters)

    @contextmanager
    def transaction(self) -> Iterator[DuckDBPyConnection]:
        """Commit on success. Closing rolls back an unfinished transaction on errors."""
        with self.get_conn() as conn:
            conn.begin()
            yield conn
            conn.commit()

    def run_many(self, sql: str, rows: Iterable[tuple | list | dict], *, batch_size: int = 1000) -> int:
        """Execute one DML statement per parameter set and commit all batches together.

        Return the number of input rows processed, independent of how many rows changed.
        """
        if type(batch_size) is not int or batch_size < 1:
            raise ValueError("batch_size must be a positive integer")
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("sql must be a non-empty SQL string")
        source = iter(rows)
        batch = list(islice(source, batch_size))
        if not batch:
            return 0
        processed = 0
        with self.transaction() as conn:
            statements = conn.extract_statements(sql)
            kind = driver().StatementType
            if len(statements) != 1 or statements[0].type not in (
                kind.INSERT,
                kind.UPDATE,
                kind.DELETE,
                kind.MERGE_INTO,
            ):
                raise ValueError("run_many requires one INSERT, UPDATE, DELETE or MERGE statement")
            while batch:
                conn.executemany(sql, batch)
                processed += len(batch)
                batch = list(islice(source, batch_size))
        return processed

    def test_connection(self) -> tuple[bool, str]:
        """Run the Airflow connection check without exposing driver exception details."""
        try:
            with self.get_conn(probe=True) as conn:
                if conn.execute("SELECT 1").fetchone() == (1,):
                    return True, "DuckDB responded to SELECT 1"
        except Exception:
            pass
        return False, "DuckDB connection check failed. Verify the database, driver and credentials."
