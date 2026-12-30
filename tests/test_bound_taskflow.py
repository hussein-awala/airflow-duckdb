from __future__ import annotations

import duckdb
import pytest
from airflow.sdk import DAG
from airflow_duckdb.decorators.duckdb import DuckDBQuery, duckdb_task


@pytest.mark.parametrize("value", ["O'Brien", "{{ params.missing }}", "query.sql", "a; b", None])
def test_dynamic_values_are_bound_verbatim(value):
    @duckdb_task
    def report(name):
        return DuckDBQuery("SELECT $name AS customer", {"name": name})

    op = report(value).operator
    assert op.execute(context={}) == [{"customer": value}]
    assert op.parameters is None and op.query == ""


def test_query_file_and_positional_parameters(tmp_path):
    (tmp_path / "input.sql.j2").write_text("SELECT ? + {{ params.offset }} AS amount")
    with DAG("bound", schedule=None, template_searchpath=[str(tmp_path)]):

        @duckdb_task
        def compute():
            return DuckDBQuery("input.sql.j2", (3,))

        op = compute().operator
    assert op.execute(context={"params": {"offset": 4}}) == [{"amount": 7}]


def test_retry_does_not_keep_previous_parameters():
    values = iter(["bad", "42"])

    @duckdb_task
    def number():
        return DuckDBQuery("SELECT ?::INT AS n", [next(values)])

    op = number().operator
    with pytest.raises(duckdb.ConversionException):
        op.execute(context={})
    assert op.parameters is None and op.query == ""
    assert op.execute(context={}) == [{"n": 42}]


def test_reject_ambiguous_or_malformed_queries():
    @duckdb_task(parameters=[1])
    def ambiguous():
        return DuckDBQuery("SELECT ?", [2])

    with pytest.raises(ValueError, match="either"):
        ambiguous().operator.execute(context={})
    with pytest.raises(ValueError, match="SQL"):
        DuckDBQuery(" ", [])
    with pytest.raises(TypeError, match="parameters"):
        DuckDBQuery("SELECT ?", "value")
    assert "private" not in repr(DuckDBQuery("SELECT ?", ["private"]))
