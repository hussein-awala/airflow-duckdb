from __future__ import annotations

import os
import time

import pytest
from airflow_duckdb.sensors.duckdb import DuckDBSensor


def test_marker_files_and_byte_boundary(tmp_path):
    path = tmp_path / "producer's marker"
    marker = DuckDBSensor(task_id="marker", file_pattern=str(path))
    data = DuckDBSensor(task_id="data", file_pattern=str(path), min_file_bytes=3)
    assert not data.poke({})
    path.touch()
    assert marker.poke({})
    assert not data.poke({})
    path.write_bytes(b"ab")
    assert not data.poke({})
    path.write_bytes(b"abc")
    assert data.poke({})


def test_each_partition_must_pass_all_filters(tmp_path):
    ready = DuckDBSensor(
        task_id="parts",
        file_pattern=str(tmp_path / "*.csv"),
        min_files=2,
        min_file_bytes=4,
        min_file_age_seconds=300,
    )
    old = time.time() - 600
    for name, contents in (("empty.csv", b""), ("first.csv", b"1234"), ("ignored.txt", b"1234")):
        path = tmp_path / name
        path.write_bytes(contents)
        os.utime(path, (old, old))
    second = tmp_path / "second.csv"
    second.write_bytes(b"56789")
    assert not ready.poke({})
    os.utime(second, (old, old))
    assert ready.poke({})
    second.write_bytes(b"new")
    assert not ready.poke({})


def test_age_only_allows_an_old_empty_file(tmp_path):
    path = tmp_path / "marker"
    path.touch()
    sensor = DuckDBSensor(task_id="old", file_pattern=str(path), min_file_age_seconds=300)
    assert not sensor.poke({})
    old = time.time() - 600
    os.utime(path, (old, old))
    assert sensor.poke({})


@pytest.mark.parametrize("option", ["min_file_bytes", "min_file_age_seconds"])
@pytest.mark.parametrize("value", [True, -1, 0.1, "1"])
def test_invalid_file_filters(option, value):
    with pytest.raises(ValueError, match=option):
        DuckDBSensor(task_id="parts", file_pattern="*.csv", **{option: value})


@pytest.mark.parametrize("option", ["min_file_bytes", "min_file_age_seconds"])
def test_file_filters_require_a_pattern(option):
    with pytest.raises(ValueError, match="requires file_pattern"):
        DuckDBSensor(task_id="parts", table="orders", **{option: 1})
