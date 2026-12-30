from __future__ import annotations

import csv
import gzip
import json

import duckdb
import pytest
from airflow.exceptions import AirflowException
from airflow_duckdb.operators.export import DuckDBExportOperator


def write(target, **options):
    return DuckDBExportOperator(
        task_id="out",
        destination=str(target),
        query="SELECT i AS id, $label AS label FROM range(3) t(i) ORDER BY i",
        parameters={"label": "O'Brien, 🍋"},
        **options,
    ).execute(context={})


@pytest.mark.parametrize("ext", [".jsonl", ".ndjson", ".jsonl.gz", ".NDJSON.GZ", ".json.gz", ".csv.gz"])
def test_text_round_trip(tmp_path, ext):
    target = tmp_path / ("export.v2" + ext)
    info = write(target)
    assert info["bytes"] == target.stat().st_size
    data = (
        gzip.decompress(target.read_bytes()).decode() if ext.lower().endswith(".gz") else target.read_text()
    )
    expected = [{"id": i, "label": "O'Brien, 🍋"} for i in range(3)]
    if ext == ".json.gz":
        assert json.loads(data) == expected
    elif ext == ".csv.gz":
        assert list(csv.DictReader(data.splitlines())) == [dict(row, id=str(row["id"])) for row in expected]
    else:
        assert [json.loads(line) for line in data.splitlines()] == expected


@pytest.mark.parametrize("codec", ["zstd", "gzip", "snappy", "uncompressed"])
def test_parquet_compression(tmp_path, codec):
    path = tmp_path / "part.parquet"
    write(path, parquet_compression=codec)
    with duckdb.connect() as conn:
        assert conn.execute(
            "SELECT DISTINCT compression FROM parquet_metadata(?)", [str(path)]
        ).fetchall() == [(codec.upper(),)]


def test_inclusive_limits_preserve_previous_result(tmp_path):
    target = tmp_path / "part.jsonl.gz"
    size = write(target, min_rows=3, max_rows=3)["bytes"]
    assert write(target, overwrite=True, max_bytes=size)["bytes"] == size
    target.write_bytes(b"previous")
    for options in ({"max_rows": 2}, {"max_bytes": size - 1}):
        with pytest.raises(AirflowException, match="expected at most"):
            write(target, overwrite=True, **options)
        assert target.read_bytes() == b"previous"
        assert list(tmp_path.iterdir()) == [target]


@pytest.mark.parametrize(
    ("path", "options"),
    [
        ("data.parquet.gz", {}),
        ("data.csv", {"parquet_compression": "gzip"}),
        ("data.parquet", {"parquet_compression": "other"}),
        ("data.csv", {"max_rows": True}),
        ("data.csv", {"min_rows": 5, "max_rows": 2}),
        ("data.csv", {"max_bytes": 0}),
        ("data.csv", {"max_bytes": True}),
    ],
)
def test_bad_options_leave_no_artifacts(tmp_path, path, options):
    with pytest.raises(ValueError):
        write(tmp_path / path, **options)
    assert not list(tmp_path.iterdir())
