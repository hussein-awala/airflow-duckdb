from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import duckdb
import pytest
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.sensors.duckdb import DuckDBSensor


@pytest.mark.parametrize("use_connection", [True, False])
def test_probe_never_creates_a_file_or_changes_the_writer(tmp_path, use_connection):
    path = tmp_path / "typo.duckdb"
    config = {"access_mode": "read_write", "threads": 1}
    connection = SimpleNamespace(
        conn_type="duckdb", host=str(path), password=None, extra_dejson={"config": config}
    )
    hook = DuckDBHook("warehouse") if use_connection else DuckDBHook(database=str(path), config=config)
    with patch.object(DuckDBHook, "get_connection", return_value=connection):
        ok, message = hook.test_connection()
        assert not ok and str(path) not in message and not path.exists()
        hook.run("CREATE TABLE t(id INT)")
        assert hook.test_connection()[0]
        hook.run("INSERT INTO t VALUES (1)")
        assert hook.get_first("FROM t") == (1,)
    assert config == {"access_mode": "read_write", "threads": 1}
    assert hook.read_only is False


@pytest.mark.parametrize("key", ["access_mode", "ACCESS_MODE", "Access_Mode"])
def test_explicit_read_only_wins_over_config(tmp_path, key):
    path = str(tmp_path / "db.duckdb")
    DuckDBHook(database=path).run("CREATE TABLE t(n INT)")
    hook = DuckDBHook(database=path, read_only=True, config={key: "read_write", "threads": 2})
    with hook.get_conn() as conn:
        assert conn.execute("SELECT current_setting('threads')").fetchone() == (2,)
        with pytest.raises(duckdb.Error):
            conn.execute("INSERT INTO t VALUES (1)")
    assert hook.get_first("FROM t") is None


def test_sensor_stays_read_only_with_writer_connection(tmp_path):
    path = tmp_path / "later.duckdb"
    conn = SimpleNamespace(
        conn_type="duckdb",
        host=str(path),
        password=None,
        extra_dejson={"config": {"access_mode": "READ_WRITE"}},
    )
    with patch.object(DuckDBHook, "get_connection", return_value=conn):
        task = DuckDBSensor(task_id="ready", duckdb_conn_id="warehouse", table="t")
        assert not task.poke({})
        assert not path.exists()


@pytest.mark.parametrize(
    "connection",
    [
        SimpleNamespace(conn_type="other"),
        SimpleNamespace(conn_type="duckdb", extra_dejson={}, host=None),
        SimpleNamespace(conn_type="duckdb", extra_dejson={"config": "bad"}, host="test"),
        SimpleNamespace(conn_type="duckdb", extra_dejson={}, host="test", password="unsupported"),
    ],
)
def test_probe_masks_invalid_connection_details(connection):
    with (
        patch.object(DuckDBHook, "get_connection", return_value=connection),
        patch.object(duckdb, "connect") as connect,
    ):
        ok, message = DuckDBHook("warehouse").test_connection()
        assert not ok and "unsupported" not in message
        connect.assert_not_called()
