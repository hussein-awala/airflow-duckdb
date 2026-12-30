from __future__ import annotations

from collections import UserList

import pytest
from airflow.exceptions import AirflowException
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.export import DuckDBExportOperator
from airflow_duckdb.operators.import_file import DuckDBImportOperator


def load(db, source, **options):
    return DuckDBImportOperator(task_id="combine", database=db, source=source, table="t", **options).execute(
        context={}
    )


@pytest.mark.parametrize("ext", ["parquet", "csv", "json", "jsonl.gz"])
def test_merge_schema_and_trace_exports(tmp_path, ext):
    exports = []
    for i, column in enumerate(["first_name", "surname"]):
        folder = tmp_path / f"part={i}"
        folder.mkdir()
        exports.append(
            DuckDBExportOperator(
                task_id=f"export_{i}",
                destination=str(folder / f"out[{i}].{ext}"),
                query=f"SELECT ? AS {column}",
                parameters=[i + 1],
                checksum=True,
            ).execute(context={})
        )
    db = str(tmp_path / "store.db")
    result = load(
        db, UserList(exports), union_by_name=True, hive_partitioning=True, filename_column="source path"
    )
    assert result["rows"] == 2
    hook = DuckDBHook(database=db)
    assert hook.get_records('SELECT first_name, surname, part, "source path" FROM t ORDER BY part') == [
        (1, None, 0, exports[0]["path"]),
        (None, 2, 1, exports[1]["path"]),
    ]
    exports[1]["rows"] = 2
    with pytest.raises(AirflowException, match="reported 3"):
        load(db, exports, mode="replace", union_by_name=True)
    assert hook.get_first("SELECT count(*) FROM t") == (2,)
    assert hook.get_first('SELECT count("source path") FROM t') == (2,)


def test_select_exact_files_and_disable_partitions(tmp_path):
    folder = tmp_path / "part=2020"
    folder.mkdir()
    paths = []
    for i in [3, 5, 7]:
        path = folder / f"{i}.csv"
        path.write_text(f"id\n{i}\n")
        paths.append(str(path))
    db = str(tmp_path / "store.db")
    load(db, paths[::2], hive_partitioning=False)
    assert DuckDBHook(database=db).get_records("FROM t ORDER BY id") == [(3,), (7,)]


@pytest.mark.parametrize(
    "source",
    [
        [],
        ["a.csv", "a.csv"],
        ["a.csv", "./a.csv"],
        ["a.csv", "b.parquet"],
        ["a.csv", {"path": "b.csv", "rows": 0}],
        ["a.csv", ""],
        ["s3://bucket/a.csv"],
        [None],
    ],
)
def test_bad_lists(tmp_path, source):
    db = tmp_path / "data.db"
    with pytest.raises(ValueError):
        load(str(db), source)
    assert not db.exists()


@pytest.mark.parametrize(
    "options",
    [{"filename_column": " "}, {"filename_column": False}, {"hive_partitioning": 1}, {"union_by_name": 1}],
)
def test_bad_reader_options(tmp_path, options):
    with pytest.raises(ValueError):
        load(str(tmp_path / "data.db"), "x.csv", **options)


def test_mapped_dag_loads_both_outputs_before_checking():
    import runpy
    from pathlib import Path

    path = Path(__file__).parents[1] / "examples" / "local" / "combine_files.py"
    dag = runpy.run_path(str(path))["load"].dag
    assert dag.get_task("load").upstream_task_ids == {"publish"}
    assert dag.get_task("verify").upstream_task_ids == {"load"}
