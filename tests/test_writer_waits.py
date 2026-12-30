from __future__ import annotations

import subprocess
import sys
from unittest.mock import patch

import duckdb
import pytest
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.sensors.duckdb import DuckDBSensor


def test_sensor_waits_for_an_actual_writer(tmp_path):
    path = str(tmp_path / "events.duckdb")
    sensor = DuckDBSensor(task_id="ready", database=path, table="events", wait_on_lock=True, min_rows=1)
    writer = """
import duckdb, sys
with duckdb.connect(sys.argv[1]) as conn:
    conn.execute("CREATE TABLE events AS SELECT 1 AS id")
    print("ready", flush=True)
    sys.stdin.read()
"""
    with subprocess.Popen(
        [sys.executable, "-c", writer, path], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    ) as proc:
        try:
            assert proc.stdout.readline().strip() == "ready"
            assert not sensor.poke({})
            with pytest.raises(duckdb.IOException, match="Could not set lock"):
                DuckDBSensor(task_id="strict", database=path, table="events").poke({})
        finally:
            proc.communicate(timeout=15)
    assert proc.returncode == 0
    assert sensor.poke({})


def test_wait_for_rows_in_quoted_table(tmp_path):
    path = str(tmp_path / "data.duckdb")
    hook = DuckDBHook(database=path)
    task = DuckDBSensor(task_id="ready", database=path, schema="a.b", table='new"list', min_rows=2)
    hook.run('CREATE SCHEMA "a.b"; CREATE TABLE "a.b"."new""list" (n INT)')
    assert not task.poke({})
    hook.run('INSERT INTO "a.b"."new""list" VALUES (1)')
    assert not task.poke({})
    hook.run('INSERT INTO "a.b"."new""list" VALUES (NULL)')
    assert task.poke({})


@pytest.mark.parametrize("error", ["Could not set lock on file: operation not supported", "disk full"])
def test_other_io_errors_surface(error):
    sensor = DuckDBSensor(task_id="ready", table="events", wait_on_lock=True)
    with patch.object(DuckDBHook, "get_conn", side_effect=duckdb.IOException(error)):
        with pytest.raises(duckdb.IOException):
            sensor.poke({})


@pytest.mark.parametrize(
    "options", [{"min_rows": -1}, {"min_rows": True}, {"min_rows": 0.5}, {"wait_on_lock": "false"}]
)
def test_bad_options(options):
    with pytest.raises(ValueError):
        DuckDBSensor(task_id="ready", table="events", **options)


def test_min_rows_requires_table():
    with pytest.raises(ValueError, match="requires table"):
        DuckDBSensor(task_id="ready", query="SELECT true", min_rows=1)
