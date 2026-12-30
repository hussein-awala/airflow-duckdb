from __future__ import annotations

import pytest
from airflow_duckdb.hooks.duckdb import DuckDBHook


def test_scalar_keeps_null_and_false_separate_from_missing():
    hook = DuckDBHook()
    assert hook.get_scalar("SELECT ?", [None]) is None
    assert hook.get_scalar("SELECT $n > 0", {"n": 0}) is False
    assert hook.get_scalar("SELECT count(*) FROM range(45)") == 45


@pytest.mark.parametrize("sql", ["SELECT 1 WHERE FALSE", "FROM range(2)", "SELECT 1, 2"])
def test_scalar_checks_both_dimensions(sql):
    with pytest.raises(ValueError, match="one row and one column"):
        DuckDBHook().get_scalar(sql)


@pytest.mark.parametrize("sql", ["CREATE TABLE t(i INT)", "CREATE TABLE t(i INT); SELECT 1"])
def test_scalar_rejects_writes_before_execution(tmp_path, sql):
    hook = DuckDBHook(database=str(tmp_path / "store.duckdb"))
    with pytest.raises(ValueError, match="one SELECT"):
        hook.get_scalar(sql)
    assert not hook.table_exists("t")


def test_inspect_schema_with_literal_names(tmp_path):
    hook = DuckDBHook(database=str(tmp_path / "store.duckdb"))
    hook.run("""
        CREATE SCHEMA "a.b";
        CREATE TABLE "a.b"."orders'24"(z DECIMAL(8,2), a INT);
        CREATE VIEW "a.b".totals AS SELECT sum(a) AS n FROM "a.b"."orders'24";
    """)
    assert hook.table_exists("Orders'24", schema="A.B")
    assert not hook.table_exists("orders'24")
    assert not hook.table_exists("totals", schema="a.b")
    assert not hook.table_exists("%", schema="a.b")
    assert hook.get_columns("missing") == {}
    assert list(hook.get_columns("orders'24", schema="a.b").items()) == [
        ("z", "DECIMAL(8,2)"),
        ("a", "INTEGER"),
    ]
    assert hook.get_columns("TOTALS", schema="a.b") == {"n": "HUGEINT"}


def test_named_batches_stream_in_order_and_release_lock(tmp_path):
    path = str(tmp_path / "rows.duckdb")
    writer = DuckDBHook(database=path)
    writer.run("CREATE TABLE t AS SELECT i, NULL AS value FROM range(5) t(i)")
    hook = DuckDBHook(database=path, read_only=True)
    with hook.get_dict_batches("FROM t WHERE i < ? ORDER BY i", [3], batch_size=2) as batches:
        assert list(batches) == [
            [{"i": 0, "value": None}, {"i": 1, "value": None}],
            [{"i": 2, "value": None}],
        ]
    with hook.get_dict_batches("FROM t", batch_size=1) as batches:
        assert len(next(batches)) == 1
    writer.run("DROP TABLE t")


def test_named_batches_reject_duplicate_aliases_even_for_empty_results():
    with (
        pytest.raises(ValueError, match="unique"),
        DuckDBHook().get_dict_batches("SELECT 1 a, 2 a WHERE FALSE"),
    ):
        pytest.fail("unexpected batch")
    with (
        pytest.raises(ValueError, match="batch_size"),
        DuckDBHook().get_dict_batches("SELECT 1", batch_size=True),
    ):
        pytest.fail("unexpected batch")
