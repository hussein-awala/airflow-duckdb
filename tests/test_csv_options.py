from __future__ import annotations

import gzip

import duckdb
import pytest
from airflow.exceptions import AirflowException
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.export import DuckDBExportOperator
from airflow_duckdb.operators.import_file import DuckDBImportOperator


def load(db, source, **options):
    return DuckDBImportOperator(
        task_id="infile", source=source, table="t", database=str(db), **options
    ).execute(context={})


def write(path, **options):
    return DuckDBExportOperator(
        task_id="out",
        destination=str(path),
        query="""SELECT 'a|b' AS label, NULL AS missing,
        '' AS blank, 'NA' AS actual""",
        **options,
    ).execute(context={})


@pytest.mark.parametrize("delimiter", ["|", "\t", ";", "'"])
@pytest.mark.parametrize("header", [True, False])
def test_csv_round_trip(tmp_path, delimiter, header):
    path = tmp_path / "export.csv.gz"
    options = {"csv_header": header, "csv_delimiter": delimiter, "csv_null": "NA"}
    result = write(path, **options)
    with gzip.open(path, "rt") as stream:
        lines = stream.read().splitlines()
    assert len(lines) == 1 + header
    if header:
        assert lines[0] == delimiter.join(["label", "missing", "blank", "actual"])
    db = tmp_path / "t.db"
    load(db, result, **options)
    assert DuckDBHook(database=str(db)).get_first("FROM t") == ("a|b", None, "", "NA")


def test_typed_tab_delimited(tmp_path):
    path = tmp_path / "input.csv"
    path.write_text("id\tn\n007\tunknown\n")
    db = tmp_path / "t.db"
    load(db, str(path), csv_delimiter="\t", csv_null="unknown", column_types={"id": "VARCHAR", "n": "INT"})
    assert DuckDBHook(database=str(db)).get_first("FROM t") == ("007", None)
    with pytest.raises(ValueError, match="header"):
        load(db, str(path), csv_header=False, column_types={"id": "VARCHAR"})


@pytest.mark.parametrize(
    "opts",
    [
        {"csv_delimiter": ""},
        {"csv_delimiter": "||"},
        {"csv_delimiter": 1},
        {"csv_delimiter": '"'},
        {"csv_null": "a,b"},
        {"csv_null": "\n"},
        {"csv_null": True},
        {"csv_header": "false"},
    ],
)
def test_reject_invalid_dialects_before_io(tmp_path, opts):
    path = tmp_path / "out.csv"
    db = tmp_path / "t.db"
    with pytest.raises(ValueError):
        write(path, **opts)
    with pytest.raises(ValueError):
        load(db, str(path), **opts)
    assert not db.exists() and not path.exists()


def test_csv_only(tmp_path):
    with pytest.raises(ValueError, match="CSV"):
        write(tmp_path / "test.json", csv_header=False)
    with pytest.raises(ValueError, match="CSV"):
        load(tmp_path / "t.db", "test.parquet", csv_null="NA")


def test_refresh_keeps_schema_keys_defaults_and_previous_rows_on_error(tmp_path):
    db = tmp_path / "t.db"
    hook = DuckDBHook(database=str(db))
    hook.run("CREATE TABLE t(id INT PRIMARY KEY, label VARCHAR DEFAULT 'ok'); INSERT INTO t VALUES (9,'old')")
    path = tmp_path / "rows.csv"
    path.write_text("id\n1\n2\n")
    for _ in range(2):
        assert load(db, str(path), mode="refresh")["rows"] == 2
    with pytest.raises(AirflowException):
        load(db, str(path), mode="refresh", min_rows=3)
    path.write_text("id\n3\n3\n")
    with pytest.raises(duckdb.ConstraintException):
        load(db, str(path), mode="refresh")
    assert hook.get_records("FROM t ORDER BY id") == [(1, "ok"), (2, "ok")]
