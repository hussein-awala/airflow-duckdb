from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import duckdb
import pytest
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.local import DuckDBOperator


def connection(host, password=None, **extra):
    return SimpleNamespace(conn_type="duckdb", host=host, extra_dejson=extra, password=password)


def test_hook_and_operator_share_connection(tmp_path):
    path = str(tmp_path / "test.duckdb")
    with patch.object(
        DuckDBHook, "get_connection", return_value=connection(path, config={"threads": 1})
    ) as get:
        task = DuckDBOperator(
            task_id="read", duckdb_conn_id="warehouse", query="FROM data", do_xcom_push=True
        )
        get.assert_not_called()
        hook = DuckDBHook("warehouse")
        hook.run("CREATE TABLE data AS SELECT ? AS n", [42])
        assert hook.get_first("SELECT current_setting('threads')") == (1,)
        assert DuckDBHook("warehouse", config={"threads": 2}).get_first(
            "SELECT current_setting('threads')"
        ) == (2,)
        assert task.execute(context={}) == [{"n": 42}]
        get.assert_called_with("warehouse")


def test_motherduck_password_is_never_logged(caplog):
    hook = DuckDBHook("cloud")
    with (
        patch.object(hook, "get_connection", return_value=connection("md:analytics", "a+b")),
        patch.object(duckdb, "connect", side_effect=duckdb.IOException("token=a+b")) as connect,
        pytest.raises(RuntimeError, match="MotherDuck") as failure,
    ):
        hook.get_conn()
    assert connect.call_args.args[0] == "md:analytics?motherduck_token=a%2Bb"
    assert "a+b" not in str(failure.value) + caplog.text


def test_reject_inline_token():
    with pytest.raises(ValueError, match="password"):
        DuckDBHook(database="md:db?motherduck_token=secret").get_conn()


def test_retry_lock_only():
    hook = DuckDBHook(database="db", lock_timeout=1)
    with patch.object(
        duckdb, "connect", side_effect=[duckdb.IOException("Could not set lock on file"), "ok"]
    ) as connect:
        assert hook.get_conn() == "ok"
        assert connect.call_count == 2
    with (
        patch.object(duckdb, "connect", side_effect=duckdb.IOException("disk full")) as connect,
        pytest.raises(duckdb.IOException),
    ):
        hook.get_conn()
    connect.assert_called_once()


def test_lock_deadline():
    with (
        patch.object(duckdb, "connect", side_effect=duckdb.IOException("Could not set lock")),
        pytest.raises(duckdb.IOException),
    ):
        DuckDBHook(database="db", lock_timeout=0.01).get_conn()


def test_byte_budget_rolls_back(tmp_path):
    path = str(tmp_path / "data.duckdb")
    hook = DuckDBHook(database=path)
    hook.run("CREATE TABLE t(n INTEGER)")
    task = DuckDBOperator(
        task_id="export",
        database=path,
        transactional=True,
        do_xcom_push=True,
        query="INSERT INTO t VALUES (1); SELECT repeat('🍋',50) AS fruit",
        max_xcom_bytes=100,
    )
    with pytest.raises(ValueError, match="max_xcom_bytes"):
        task.execute(context={})
    assert hook.get_first("FROM t") is None


@pytest.mark.parametrize("size", [0, -1, True, "100"])
def test_invalid_byte_budget(size):
    with pytest.raises(ValueError, match="max_xcom_bytes"):
        DuckDBOperator(task_id="test", query="SELECT 1", max_xcom_bytes=size).execute(context={})


def test_airflow_connection_check():
    assert DuckDBHook().test_connection()[0]
    with patch.object(DuckDBHook, "get_conn", side_effect=RuntimeError("sensitive")):
        ok, message = DuckDBHook().test_connection()
    assert not ok
    assert "sensitive" not in message
