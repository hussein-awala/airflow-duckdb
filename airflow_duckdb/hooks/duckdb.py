"""Airflow connection handling for local DuckDB files and MotherDuck."""

from __future__ import annotations

import math
import os
import time
from urllib.parse import quote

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

    def get_conn(self):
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
        # Table sensors use automatic mode to avoid creating files while waiting.
        read_only = self.read_only
        if read_only is None:
            read_only = not database.startswith((":memory:", "md:"))
        config = {**config, **self.config}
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

    def run(self, sql: str, parameters=None) -> None:
        """Execute trusted SQL with optional bound values."""
        with self.get_conn() as conn:
            conn.execute(sql, parameters)

    def test_connection(self) -> tuple[bool, str]:
        """Run the Airflow connection check without exposing driver exception details."""
        try:
            if self.get_first("SELECT 1") == (1,):
                return True, "DuckDB responded to SELECT 1"
        except Exception:
            pass
        return False, "DuckDB connection check failed. Verify the database, driver and credentials."
