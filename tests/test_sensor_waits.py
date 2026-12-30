from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import duckdb
import pytest
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.sensors.duckdb import DuckDBSensor


@pytest.mark.parametrize("use_connection", [False, True])
def test_wait_for_database_then_table(tmp_path, use_connection):
    path = tmp_path / "warehouse.duckdb"
    connection = SimpleNamespace(conn_type="duckdb", extra_dejson={"database": str(path)}, password=None)
    sensor = DuckDBSensor(
        task_id="wait",
        database=None if use_connection else str(path),
        duckdb_conn_id="warehouse" if use_connection else None,
        schema="Sales",
        table="Orders",
    )
    with patch.object(DuckDBHook, "get_connection", return_value=connection):
        assert not sensor.poke({})
        assert not path.exists()
        DuckDBHook(database=str(path)).run("CREATE SCHEMA sales; CREATE TABLE sales.orders(id INT)")
        assert sensor.poke({})
        DuckDBHook(database=str(path)).run("DROP TABLE sales.orders")
        assert not sensor.poke({})


def test_read_only_wait_is_limited_to_missing_database(tmp_path):
    path = tmp_path / "warehouse.duckdb"
    sensor = DuckDBSensor(task_id="wait", query="SELECT true", database=str(path), read_only=True)
    assert not sensor.poke({})
    path.write_text("invalid database")
    with pytest.raises(duckdb.IOException):
        sensor.poke({})
    with pytest.raises(duckdb.IOException):
        DuckDBSensor(task_id="source", query="SELECT * FROM read_csv('absent.csv')").poke({})


def test_missing_table_in_memory():
    assert not DuckDBSensor(task_id="wait", table="not_here").poke({})


def test_wait_for_all_parts(tmp_path):
    task = DuckDBSensor(task_id="parts", file_pattern=str(tmp_path / "*.csv"), min_files=2)
    (tmp_path / "1.csv").touch()
    (tmp_path / "2.pending").touch()
    assert not task.poke({})
    (tmp_path / "2.pending").rename(tmp_path / "2.csv")
    assert task.poke({})


@pytest.mark.parametrize("minimum", [0, -1, True, 1.5])
def test_invalid_file_count(minimum):
    with pytest.raises(ValueError, match="min_files"):
        DuckDBSensor(task_id="parts", file_pattern="*.csv", min_files=minimum)


def test_file_count_requires_pattern():
    with pytest.raises(ValueError, match="file_pattern"):
        DuckDBSensor(task_id="table", table="orders", min_files=2)
