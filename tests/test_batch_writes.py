from __future__ import annotations

from unittest.mock import patch

import duckdb
import pytest
from airflow_duckdb.hooks.duckdb import DuckDBHook


@pytest.fixture
def hook(tmp_path):
    hook = DuckDBHook(database=str(tmp_path / "events.duckdb"))
    hook.run("CREATE TABLE events (id INTEGER PRIMARY KEY, label VARCHAR)")
    return hook


def test_run_many_positional_and_named(hook):
    rows = ((i, "O'Brien" if i else None) for i in range(5))
    assert hook.run_many("INSERT INTO events VALUES (?, ?); -- end", rows, batch_size=2) == 5
    assert hook.get_records("FROM events ORDER BY id LIMIT 2") == [(0, None), (1, "O'Brien")]
    assert (
        hook.run_many(
            "UPDATE events SET label = $name WHERE id = $id",
            [{"id": 0, "name": "zero"}, {"id": 20, "name": "missing"}],
        )
        == 2
    )
    assert hook.run_many("DELETE FROM events WHERE id = ?", [[2], [4]], batch_size=1) == 2
    assert hook.get_records("FROM events ORDER BY id") == [(0, "zero"), (1, "O'Brien"), (3, "O'Brien")]


def test_empty_and_invalid_batch_sizes_do_not_connect():
    hook = DuckDBHook()
    with patch.object(hook, "get_conn") as connect:
        assert hook.run_many("INSERT INTO t VALUES (?)", iter(())) == 0
        for size in (False, 0, -1, 0.1, "20"):
            with pytest.raises(ValueError, match="batch_size"):
                hook.run_many("INSERT INTO t VALUES (?)", [(1,)], batch_size=size)
        connect.assert_not_called()


def test_constraint_failure_stops_generator_and_rolls_back(hook):
    def generate():
        yield (1, "first")
        yield (1, "duplicate")
        pytest.fail("read past a failed batch")

    with pytest.raises(duckdb.ConstraintException):
        hook.run_many("INSERT INTO events VALUES (?, ?)", generate(), batch_size=1)
    assert hook.get_records("FROM events") == []


def test_producer_failure_rolls_back_and_releases_writer(hook):
    def generate():
        yield (1, "first")
        raise RuntimeError("upstream error")

    with pytest.raises(RuntimeError, match="upstream error"):
        hook.run_many("INSERT INTO events VALUES (?, ?)", generate(), batch_size=1)
    assert DuckDBHook(database=hook.database, read_only=True).get_records("FROM events") == []


@pytest.mark.parametrize("sql", ["", "-- comment", "COMMIT", "SELECT ?", "DELETE FROM events; COMMIT"])
def test_script_and_transaction_control_rejected(hook, sql):
    with pytest.raises(ValueError):
        hook.run_many(sql, [(1,)])


def test_transaction_can_read_pending_writes_and_abort(hook):
    with hook.transaction() as conn:
        conn.execute("INSERT INTO events VALUES (1, 'kept')")
        assert conn.execute("FROM events").fetchone() == (1, "kept")
    with pytest.raises(RuntimeError, match="stop"), hook.transaction() as conn:
        conn.execute("DELETE FROM events")
        raise RuntimeError("stop")
    assert hook.get_records("FROM events") == [(1, "kept")]
    with pytest.raises(duckdb.ConnectionException):
        conn.execute("SELECT 1")
