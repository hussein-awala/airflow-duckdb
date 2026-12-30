from __future__ import annotations

import hashlib
from unittest.mock import patch

import pytest
from airflow.exceptions import AirflowException
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.export import DuckDBExportOperator
from airflow_duckdb.operators.import_file import DuckDBImportOperator


def publish(path, checksum=True):
    return DuckDBExportOperator(
        task_id="out", query="SELECT 42 AS id", destination=str(path), checksum=checksum, overwrite=True
    ).execute(context={})


def load(db, source):
    return DuckDBImportOperator(
        task_id="load", source=source, database=str(db), table="t", mode="replace"
    ).execute(context={})


@pytest.mark.parametrize("ext", ["parquet", "csv.gz", "jsonl.gz"])
def test_digest_covers_final_bytes(tmp_path, ext):
    path = tmp_path / f"part.{ext}"
    result = publish(path)
    assert result["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert load(tmp_path / "store.db", result)["rows"] == 1


def test_metadata_is_one_literal_path(tmp_path):
    path = tmp_path / "part[1].csv"
    result = publish(path)
    (tmp_path / "part1.csv").write_text("id\n99\n")
    db = tmp_path / "store.db"
    load(db, result)
    assert DuckDBHook(database=str(db)).get_first("FROM t") == (42,)


@pytest.mark.parametrize("replacement,match", [("id\n123\n", "byte count"), ("id\n99\n", "SHA-256")])
def test_changed_export_rejected_before_opening_database(tmp_path, replacement, match):
    path = tmp_path / "orders.csv"
    metadata = publish(path)
    db = tmp_path / "new.db"
    path.write_text(replacement)
    with pytest.raises(AirflowException, match=match):
        load(db, metadata)
    assert not db.exists()


def test_file_changed_during_load_rolls_back(tmp_path):
    db = tmp_path / "test.db"
    hook = DuckDBHook(database=str(db))
    hook.run("CREATE TABLE t AS SELECT 7 AS id")
    source = publish(tmp_path / "data.csv", checksum=False)
    with (
        patch(
            "airflow_duckdb.operators.import_file.file_version",
            side_effect=[(1, 1, source["bytes"], 1), (1, 2, source["bytes"], 1)],
        ),
        pytest.raises(AirflowException, match="changed during"),
    ):
        load(db, source)
    assert hook.get_first("FROM t") == (7,)


@pytest.mark.parametrize("extra", [{"bytes": True}, {"bytes": -1}, {"sha256": "abc"}, {"sha256": None}])
def test_malformed_metadata(tmp_path, extra):
    with pytest.raises(ValueError):
        load(tmp_path / "data.db", {"path": "missing.csv", "rows": 1, **extra})


def test_checksum_failure_preserves_previous_publication(tmp_path):
    path = tmp_path / "orders.csv"
    path.write_text("original")
    with pytest.raises(ValueError, match="checksum"):
        publish(path, checksum=1)
    with patch("airflow_duckdb.operators.export.file_sha256", side_effect=OSError), pytest.raises(OSError):
        publish(path)
    assert path.read_text() == "original"
    assert list(tmp_path.iterdir()) == [path]
