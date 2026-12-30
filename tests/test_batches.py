from __future__ import annotations

from unittest.mock import patch

import duckdb
import pytest
from airflow_duckdb.hooks.duckdb import DuckDBHook


def test_get_records_and_batches_with_bound_parameters():
    hook = DuckDBHook()
    sql = "SELECT i, $name AS name FROM range($n) t(i) ORDER BY i"
    values = {"name": "O'Brien", "n": 5}
    records = hook.get_records(sql, values)
    assert records == [(i, values["name"]) for i in range(5)]
    with hook.get_batches(sql, values, batch_size=2) as batches:
        assert list(batches) == [records[:2], records[2:4], records[4:]]
    with hook.get_batches("FROM range(?)", [0]) as batches:
        assert list(batches) == []


def test_batches_release_file_when_consumer_stops(tmp_path):
    path = str(tmp_path / "input.duckdb")
    writer = DuckDBHook(database=path)
    writer.run("CREATE TABLE items AS FROM range(10000)")
    reader = DuckDBHook(database=path, read_only=True)
    with reader.get_batches("FROM items ORDER BY range", batch_size=3) as batches:
        assert next(batches) == [(0,), (1,), (2,)]
    # A lingering read-only connection would prevent reopening with write access.
    writer.run("DELETE FROM items WHERE range = 0")
    assert reader.get_first("SELECT count(*) FROM items") == (9999,)


@pytest.mark.parametrize("size", [0, -1, True, 0.1, "100"])
def test_invalid_batch_sizes_do_not_open_connections(size):
    hook = DuckDBHook()
    with patch.object(hook, "get_conn") as connect:
        with pytest.raises(ValueError, match="batch_size"), hook.get_batches("SELECT 1", batch_size=size):
            pytest.fail("unexpected batch iterator")
        connect.assert_not_called()


@pytest.mark.parametrize("failed_query", [True, False])
def test_batches_release_connection_after_failure(failed_query):
    hook = DuckDBHook()
    conn = duckdb.connect()
    sql = "FROM nonexistent" if failed_query else "SELECT 1"
    with patch.object(hook, "get_conn", return_value=conn):
        with pytest.raises(duckdb.CatalogException if failed_query else RuntimeError), hook.get_batches(sql):
            raise RuntimeError("downstream failure")
    with pytest.raises(duckdb.ConnectionException):
        conn.execute("SELECT 1")
