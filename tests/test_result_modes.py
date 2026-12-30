from __future__ import annotations

import pytest
from airflow_duckdb.decorators.duckdb import duckdb_task
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.local import DuckDBOperator


def execute(query, mode, **opts):
    return DuckDBOperator(task_id="result", query=query, do_xcom_push=True, result_mode=mode, **opts).execute(
        context={}
    )


def test_row_and_scalar_types():
    assert execute("SELECT 1 AS n, NULL AS missing", "row") == {"n": 1, "missing": None}
    assert execute("SELECT NULL", "scalar") is None
    assert execute("SELECT false", "scalar") is False
    assert execute("SELECT 0", "scalar") == 0
    assert execute("SELECT [1,2]", "scalar") == [1, 2]
    assert execute("SELECT 1.230::DECIMAL(8,3)", "scalar", xcom_format="json") == "1.230"
    assert execute("SELECT from_hex('ff00') AS payload", "row", xcom_format="json") == {"payload": "/wA="}


@pytest.mark.parametrize(
    ("mode", "query", "message"),
    [
        ("row", "FROM range(0)", "one row"),
        ("scalar", "FROM range(0)", "one row"),
        ("row", "FROM range(2)", "one row"),
        ("scalar", "FROM range(2)", "one row"),
        ("scalar", "SELECT 1,2", "one column"),
        ("row", "SELECT 1 AS x, 2 AS x", "unique"),
        ("other", "SELECT 1", "result_mode"),
    ],
)
def test_shape_contracts_rollback(tmp_path, mode, query, message):
    db = str(tmp_path / "events.duckdb")
    hook = DuckDBHook(database=db)
    hook.run("CREATE TABLE t(n INT)")
    with pytest.raises(ValueError, match=message):
        execute("INSERT INTO t VALUES (1); " + query, mode, database=db, transactional=True)
    assert hook.get_first("FROM t") is None


@pytest.mark.parametrize(("mode", "size"), [("scalar", 6), ("row", 13), ("rows", 15)])
def test_byte_budget_measures_return_shape(mode, size):
    query = "SELECT '🍋' AS x"
    assert execute(query, mode, max_xcom_bytes=size)
    with pytest.raises(ValueError, match="max_xcom_bytes"):
        execute(query, mode, max_xcom_bytes=size - 1)


def test_taskflow_returns_bound_scalar():
    @duckdb_task(result_mode="scalar", parameters=[42])
    def value():
        return "SELECT ?"

    assert value().operator.execute(context={}) == 42
