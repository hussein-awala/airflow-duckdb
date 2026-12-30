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


def test_bound_filenames_remain_values(tmp_path):
    (tmp_path / "input.sql").write_text("SELECT ? AS filename, ? AS other")
    (tmp_path / "report.sql").write_text("unrelated file contents")
    with DAG("bound_values", template_searchpath=[str(tmp_path)]) as dag:
        task = DuckDBOperator(
            task_id="test",
            query="input.sql",
            parameters=["report.sql", "{{ params.name }}.sql.j2"],
            do_xcom_push=True,
        )
    task.resolve_template_files()
    task.render_template_fields({"params": {"name": "archive"}}, jinja_env=dag.get_template_env())
    assert task.execute(context={}) == [{"filename": "report.sql", "other": "archive.sql.j2"}]


def test_transaction_commits_after_result_validation(tmp_path):
    database = str(tmp_path / "ledger.duckdb")
    result = execute(
        "CREATE TABLE ledger (n INT); INSERT INTO ledger VALUES (?);",
        database=database,
        transactional=True,
        parameters=[7],
    )
    assert result is None
    assert execute("FROM ledger", database=database, do_xcom_push=True) == [{"n": 7}]


@pytest.mark.parametrize(
    ("last", "error"),
    [
        ("FROM missing_table", duckdb.Error),
        ("SELECT 1 AS x, 2 AS x", ValueError),
        ("FROM range(10)", ValueError),
    ],
)
def test_transaction_rollback(tmp_path, last, error):
    database = str(tmp_path / "ledger.duckdb")
    execute("CREATE TABLE ledger (n INT)", database=database)
    with pytest.raises(error):
        execute(
            f"INSERT INTO ledger VALUES (1); {last}",
            database=database,
            transactional=True,
            do_xcom_push=True,
            max_xcom_rows=2,
        )
    assert execute("FROM ledger", database=database, do_xcom_push=True) == []


def test_transaction_control_is_explicit():
    with pytest.raises(ValueError, match="explicit transaction"):
        execute("BEGIN; SELECT 1; COMMIT;", transactional=True)
    assert execute("BEGIN; SELECT 1; COMMIT;") is None


def test_interrupt_only_during_execution(monkeypatch):
    from unittest.mock import MagicMock

    task = DuckDBOperator(task_id="test", query="SELECT 1")
    conn = MagicMock()
    conn.__enter__.return_value = conn
    conn.execute.side_effect = lambda *args: task.on_kill()
    monkeypatch.setattr(duckdb, "connect", lambda *args, **kwargs: conn)
    task.on_kill()
    task.execute(context={})
    task.on_kill()
    conn.interrupt.assert_called_once_with()
