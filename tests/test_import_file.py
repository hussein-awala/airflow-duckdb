from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import duckdb
import pytest
from airflow.exceptions import AirflowException
from airflow.sdk import Asset
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.export import DuckDBExportOperator
from airflow_duckdb.operators.import_file import DuckDBImportOperator


def load(database, source, **kwargs):
    task = DuckDBImportOperator(
        task_id="import_data", database=str(database), source=source, table="orders", **kwargs
    )
    return task.execute(context={})


@pytest.mark.parametrize(
    "ext", ["parquet", "csv", "json", "jsonl", "ndjson", "csv.gz", "json.gz", "jsonl.gz"]
)
def test_round_trip(tmp_path, ext):
    db = tmp_path / "warehouse.duckdb"
    result = DuckDBExportOperator(
        task_id="out",
        query="SELECT i AS id FROM range(4) t(i)",
        destination=str(tmp_path / f"orders' file.{ext}"),
    ).execute(context={})
    assert load(db, result, min_rows=4, max_rows=4) == {"schema": "main", "table": "orders", "rows": 4}
    assert DuckDBHook(database=str(db), read_only=True).get_first("SELECT sum(id) FROM orders") == (6,)
    with pytest.raises(duckdb.CatalogException):
        load(db, result)


def test_replace_rollback_on_count_and_metadata_mismatch(tmp_path):
    db = tmp_path / "test.duckdb"
    source = tmp_path / "part.csv"
    source.write_text("id\n1\n2\n")
    load(db, str(source))
    source.write_text("id\n42\n")
    for value, opts in [
        (str(source), {"min_rows": 2}),
        (str(source), {"max_rows": 0}),
        ({"path": str(source), "rows": 2}, {}),
    ]:
        with pytest.raises(AirflowException):
            load(db, value, mode="replace", **opts)
        assert DuckDBHook(database=str(db)).get_records("FROM orders ORDER BY id") == [(1,), (2,)]
    assert load(db, str(source), mode="replace")["rows"] == 1


def test_append_glob_by_name_and_constraint_rollback(tmp_path):
    db = tmp_path / "test.duckdb"
    hook = DuckDBHook(database=str(db))
    hook.run("CREATE TABLE orders (id INT PRIMARY KEY, label VARCHAR)")
    for i in [1, 2]:
        (tmp_path / f"{i}.csv").write_text(f"label,id\nvalue,{i}\n")
    pattern = str(tmp_path / "*.csv")
    assert load(db, pattern, mode="append")["rows"] == 2
    with pytest.raises(duckdb.ConstraintException):
        load(db, pattern, mode="append")
    with pytest.raises(AirflowException):
        (tmp_path / "3.csv").write_text("label,id\nnew,3\n")
        load(db, str(tmp_path / "3.csv"), mode="append", min_rows=2)
    assert hook.get_records("FROM orders ORDER BY id") == [(1, "value"), (2, "value")]


def test_asset_metadata_quoted_target_and_templates(tmp_path):
    db = str(tmp_path / "test.duckdb")
    hook = DuckDBHook(database=db)
    hook.run('CREATE SCHEMA "a.b"')
    path = tmp_path / "load.json"
    path.write_text('[{"amount":3}]')
    task = DuckDBImportOperator(
        task_id="load",
        source="{{ params.path }}",
        schema="a.b",
        table='sales"data',
        database=db,
        do_xcom_push=False,
        outlets=[Asset("duckdb://demo/orders")],
    )
    task.render_template_fields({"params": {"path": str(path)}})
    events = MagicMock()
    event = events.__getitem__.return_value = SimpleNamespace(extra={"other": 1})
    assert task.execute(context={"outlet_events": events}) is None
    assert event.extra == {"other": 1, "duckdb_import": {"schema": "a.b", "table": 'sales"data', "rows": 1}}
    assert hook.get_first('FROM "a.b"."sales""data"') == (3,)


@pytest.mark.parametrize(
    "opts",
    [
        {"database": None},
        {"database": ":memory:"},
        {"mode": "ignore"},
        {"source": "data.tsv"},
        {"source": "data.parquet.gz"},
        {"source": {"rows": 1}},
        {"source": {"path": "file.csv"}},
        {"table": " "},
        {"schema": ""},
        {"min_rows": -1},
        {"max_rows": False},
        {"min_rows": 2, "max_rows": 1},
    ],
)
def test_bad_options(tmp_path, opts):
    options = {"source": "pending.csv", "database": str(tmp_path / "test.db"), "table": "t", **opts}
    with pytest.raises(ValueError):
        DuckDBImportOperator(task_id="load", **options).execute(context={})
