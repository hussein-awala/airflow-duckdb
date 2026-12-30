from __future__ import annotations

import csv
import json
import os
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import duckdb
import pytest
from airflow.exceptions import AirflowException
from airflow.sdk import DAG, Asset
from airflow_duckdb.operators.export import DuckDBExportOperator


def export(path, query="SELECT 42 AS n", **kwargs):
    task = DuckDBExportOperator(task_id="export", query=query, destination=str(path), **kwargs)
    return task.execute(context={})


@pytest.mark.parametrize("ext", ["parquet", "csv", "json"])
def test_exports_are_readable_and_replaceable(tmp_path, ext):
    folder = tmp_path / "producer's files"
    folder.mkdir()
    target = folder / f"part.{ext}"
    result = export(target, "SELECT ? AS n; -- end", parameters=[7], min_rows=1)
    assert result == {"path": str(target), "rows": 1, "bytes": target.stat().st_size}
    assert list(folder.iterdir()) == [target]
    if ext == "parquet":
        with duckdb.connect() as conn:
            assert conn.execute("FROM read_parquet(?)", [str(target)]).fetchall() == [(7,)]
    elif ext == "json":
        assert json.loads(target.read_text()) == [{"n": 7}]
    else:
        assert list(csv.DictReader(target.read_text().splitlines())) == [{"n": "7"}]
    with pytest.raises(FileExistsError):
        export(target)
    assert export(target, "FROM range($n)", parameters={"n": 10001}, overwrite=True)["rows"] == 10001


def test_template_asset_metadata_and_disabled_xcom(tmp_path):
    (tmp_path / "input.sql").write_text("SELECT ';' AS value FROM range({{ params.count }})")
    with DAG("exports", template_searchpath=[str(tmp_path)]) as dag:
        task = DuckDBExportOperator(
            task_id="out",
            query="input.sql",
            destination=str(tmp_path / "{{ params.file }}.json"),
            outlets=[Asset("file:///data/example.json")],
            do_xcom_push=False,
        )
    task.render_template_fields({"params": {"count": 2, "file": "data"}}, jinja_env=dag.get_template_env())
    events = MagicMock()
    event = events.__getitem__.return_value = SimpleNamespace(extra={"source": "example"})
    assert task.execute(context={"outlet_events": events}) is None
    assert event.extra["source"] == "example"
    assert event.extra["duckdb_export"]["rows"] == 2
    assert json.loads((tmp_path / "data.json").read_text()) == [{"value": ";"}] * 2


@pytest.mark.parametrize(
    ("query", "error"),
    [
        ("SELECT 1 WHERE FALSE", AirflowException),
        ("SELECT CAST('bad' AS INT)", duckdb.Error),
        ("CREATE TABLE x(i INT); SELECT 1", ValueError),
        ("DELETE FROM x", ValueError),
        ("-- empty", ValueError),
    ],
)
def test_failed_retry_preserves_previous_file(tmp_path, query, error):
    target = tmp_path / "existing.parquet"
    target.write_bytes(b"previous")
    with pytest.raises(error):
        export(target, query, overwrite=True, min_rows=1)
    assert target.read_bytes() == b"previous"
    assert list(tmp_path.iterdir()) == [target]


def test_no_clobber_is_atomic(tmp_path):
    target = tmp_path / "race.csv"
    link = os.link

    def publish_first(staged, destination):
        destination.write_bytes(b"won")
        link(staged, destination)

    with patch("airflow_duckdb.operators.export.os.link", side_effect=publish_first):
        with pytest.raises(FileExistsError):
            export(target)
    assert target.read_bytes() == b"won"
    assert list(tmp_path.iterdir()) == [target]


def test_read_only_file_and_database_guard(tmp_path):
    database = str(tmp_path / "source.parquet")
    with duckdb.connect(database) as conn:
        conn.execute("CREATE TABLE t AS SELECT 42 AS n")
    with pytest.raises(ValueError, match="source database"):
        export(database, "FROM t", database=database, overwrite=True)
    target = tmp_path / "result.json"
    export(target, "FROM t", database=database, read_only=True)
    assert json.loads(target.read_text()) == [{"n": 42}]


@pytest.mark.parametrize("destination", ["s3://bucket/part.parquet", "foo.txt", "gs://bucket/a.csv"])
def test_local_formats_only(destination):
    with pytest.raises(ValueError, match="destination"):
        export(destination)
