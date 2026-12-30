from __future__ import annotations

import runpy
import sys
from pathlib import Path

import duckdb
import pytest
from airflow.sdk import DAG
from airflow_duckdb.operators.local import DuckDBOperator


def execute(query, **options):
    return DuckDBOperator(task_id="test", query=query, **options).execute(context={})


def test_worker_example():
    path = Path(__file__).parents[1] / "examples" / "local" / "worker.py"
    dag = runpy.run_path(str(path))["dag"]
    task = dag.get_task("summary")
    task.render_template_fields({"run_id": "manual__123"})
    assert task.execute(context={}) == [{"run_id": "manual__123", "total": 45}]


def test_parameter_binding_and_read_only_database(tmp_path):
    db = str(tmp_path / "test.duckdb")
    value = "O'Brien; SELECT 1"
    assert (
        execute("CREATE TABLE t(s VARCHAR); INSERT INTO t VALUES (?)", database=db, parameters=[value])
        is None
    )
    assert execute(
        "SELECT * FROM t WHERE s = $text",
        database=db,
        read_only=True,
        parameters={"text": value},
        do_xcom_push=True,
    ) == [{"s": value}]
    with pytest.raises(duckdb.Error):
        execute("DELETE FROM t", database=db, read_only=True)
    assert execute("SELECT * FROM t", database=db, do_xcom_push=True) == [{"s": value}]


def test_template_file_and_connection_settings(tmp_path):
    (tmp_path / "report.sql.j2").write_text(
        "SELECT {{ params.n }} AS n, current_setting('threads') AS threads"
    )
    with DAG("report", template_searchpath=[str(tmp_path)]) as dag:
        task = DuckDBOperator(
            task_id="report", query="report.sql.j2", config={"threads": 2}, do_xcom_push=True
        )
    task.render_template_fields({"params": {"n": 42}}, jinja_env=dag.get_template_env())
    assert task.execute(context={}) == [{"n": 42, "threads": 2}]


def test_no_truncation_or_duplicate_keys():
    assert execute("SELECT 1 WHERE FALSE", do_xcom_push=True) == []
    assert execute("FROM range(1)", do_xcom_push=True, max_xcom_rows=1) == [{"range": 0}]
    with pytest.raises(ValueError, match="exceeds"):
        execute("FROM range(2)", do_xcom_push=True, max_xcom_rows=1)
    with pytest.raises(ValueError, match="aliases"):
        execute("SELECT 1 AS x, 2 AS x", do_xcom_push=True)


@pytest.mark.parametrize("query", ["", "-- comment", ";"])
def test_empty_sql(query):
    with pytest.raises(ValueError, match="query"):
        execute(query)


def test_missing_optional_dependency(monkeypatch):
    monkeypatch.setitem(sys.modules, "duckdb", None)
    with pytest.raises(ModuleNotFoundError, match=r"airflow-duckdb\[local\]"):
        execute("SELECT 1")
