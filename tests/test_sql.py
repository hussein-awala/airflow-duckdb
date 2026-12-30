from __future__ import annotations

import json
from unittest.mock import patch

import duckdb
import pytest
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow_duckdb import sql
from airflow_duckdb.operators.duckdb import DuckDBPodOperator


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("-- header\nselect 'a;b' as label; -- tail", [{"label": "a;b"}]),
        ("SELECT 1 AS n WHERE false;", []),
        ("values (1), (2);", [{"col0": 1}, {"col0": 2}]),
        ("FROM range(2)", [{"range": 0}, {"range": 1}]),
        ("CREATE TABLE t AS SELECT 7 AS n; WITH c AS (FROM t) SELECT n FROM c;", [{"n": 7}]),
        ("SELECT 'O''Brien' AS name; /* comment */ ;", [{"name": "O'Brien"}]),
    ],
)
def test_xcom_with_duckdb(tmp_path, monkeypatch, query, expected):
    target = tmp_path / "result's.json"
    monkeypatch.setattr(sql, "XCOM_PATH", str(target))
    script = sql.prepare_query(query, push=True)
    with duckdb.connect() as conn:
        conn.execute(script)
    assert json.loads(target.read_text()) == expected


@pytest.mark.parametrize("query", ["", "; ;", "-- ignored", "/* nothing */", None])
def test_empty_query(query):
    with pytest.raises(ValueError, match="query"):
        sql.prepare_query(query, push=False)


@pytest.mark.parametrize("query", ["CREATE TABLE t(i INTEGER)", "SELECT 1; DELETE FROM t", "COPY t TO 'x'"])
def test_xcom_requires_result(query):
    with pytest.raises(ValueError, match="final SELECT"):
        sql.prepare_query(query, push=True)
    assert sql.prepare_query(query, push=False) == query


@pytest.mark.parametrize(
    "kwargs",
    [{"database": "-init"}, {"read_only": True}, {"threads": 0}, {"xcom_limit": -1}, {"threads": True}],
)
def test_invalid_options(kwargs):
    task = DuckDBPodOperator(task_id="test", query="SELECT 1", do_xcom_push=True, **kwargs)
    with pytest.raises(ValueError):
        task.execute(context={})


def test_persistent_database_and_limited_xcom(tmp_path, monkeypatch):
    target = tmp_path / "return.json"
    monkeypatch.setattr(sql, "XCOM_PATH", str(target))
    database = str(tmp_path / "test database.duckdb")
    with duckdb.connect(database) as conn:
        conn.execute("CREATE TABLE t AS FROM range(100)")
    task = DuckDBPodOperator(
        task_id="test",
        query="SELECT * FROM t ORDER BY range LIMIT 10",
        database=database,
        read_only=True,
        memory_limit="128MB",
        threads=2,
        temp_directory=str(tmp_path / "O'Brien"),
        xcom_limit=2,
        do_xcom_push=True,
    )
    with patch.object(KubernetesPodOperator, "execute"):
        task.execute(context={})
        original = task.arguments.copy()
        task.execute(context={})
        assert task.arguments == original
    assert task.arguments[:3] == ["-readonly", database, "-s"]
    with duckdb.connect(database, read_only=True) as conn:
        conn.execute(task.arguments[-1])
        assert conn.execute("SELECT current_setting('threads')").fetchone() == (2,)
        assert "O'Brien" in conn.execute("SELECT current_setting('temp_directory')").fetchone()[0]
    assert json.loads(target.read_text()) == [{"range": 0}, {"range": 1}]


@pytest.mark.parametrize(
    "query",
    [
        "SELECT $$a  \nb; -- keep me$$ AS value",
        "SELECT $msg$a; /* not a comment */  \nb$msg$ AS value; -- end",
        "SELECT /* outer /* inner */ ; */ 42 AS value;",
        "WITH t AS (SELECT 123 AS value) FROM t; /* trailing */ ;",
        "WITH t AS (SELECT 1) VALUES (42)",
        "SELECT 'O''Brien; --' AS \"quoted;name\" -- no semicolon",
        r"SELECT E'hello\';still here' AS value",
        "SELECT '🍋;''a' AS fruit; /* outer /* nested */ ; */",
    ],
)
def test_xcom_preserves_duckdb_values(tmp_path, monkeypatch, query):
    target = tmp_path / "output.json"
    monkeypatch.setattr(sql, "XCOM_PATH", str(target))
    with duckdb.connect() as conn:
        result = conn.execute(query)
        expected = [
            dict(zip([c[0] for c in result.description], row, strict=True)) for row in result.fetchall()
        ]
        conn.execute(sql.prepare_query(query, push=True))
    assert json.loads(target.read_text()) == expected


def test_keeps_setup_and_only_rewrites_final_statement():
    prefix = "CREATE TABLE t AS SELECT $$a  \nb;$$ AS message;\n-- final result\n"
    assert sql.prepare_query(prefix + "SELECT * FROM t;", push=True).startswith(prefix + "COPY (SELECT")


@pytest.mark.parametrize(
    "query",
    [
        "WITH c AS (SELECT 1) DELETE FROM t",
        "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c",
        "SELECT /* unfinished",
        "SELECT 'unterminated",
        "SELECT $q$unfinished",
    ],
)
def test_rejects_invalid_export(query):
    with pytest.raises(ValueError):
        sql.prepare_query(query, push=True)


def test_pod_arguments_escape_kubernetes_dollar_expansion():
    query = "SELECT $$a; $(LABEL)$$ AS value"
    task = DuckDBPodOperator(task_id="test", query=query, database="/tmp/$(LABEL).duckdb")
    with patch.object(KubernetesPodOperator, "execute"):
        task.execute(context={})
    assert task.arguments == ["/tmp/$$(LABEL).duckdb", "-s", "SELECT $$$$a; $$(LABEL)$$$$ AS value"]
    assert task.query == query


def test_xcom_cap_counts_utf8_bytes_before_sidecar(tmp_path, monkeypatch):
    target = tmp_path / "return.json"
    monkeypatch.setattr(sql, "XCOM_PATH", str(target))
    with duckdb.connect() as conn:
        with pytest.raises(duckdb.Error, match="exceeds max_xcom_bytes"):
            conn.execute(
                sql.prepare_query("SELECT repeat('🍋', 100) AS fruit", push=True, max_xcom_bytes=300)
            )
        assert not target.exists()
        conn.execute(sql.prepare_query("SELECT 1 AS n", push=True, max_xcom_bytes=100))
    assert json.loads(target.read_text()) == [{"n": 1}]


@pytest.mark.parametrize("limit", [True, -1, 0, "1024"])
def test_invalid_byte_limit(limit):
    with pytest.raises(ValueError, match="max_xcom_bytes"):
        sql.prepare_query("SELECT 42", push=True, max_xcom_bytes=limit)
