from __future__ import annotations

import pytest
from airflow.exceptions import AirflowException
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.check import DuckDBCheckOperator


def check(query, **options):
    return DuckDBCheckOperator(task_id="verify", query=query, **options).execute(context={})


@pytest.mark.parametrize("expr", ["1", "'false'", "'true'", "[1]", "'NaN'::DOUBLE"])
def test_strict_check_requires_true_boolean(expr):
    assert check("SELECT " + expr, do_xcom_push=True) is True
    with pytest.raises(AirflowException, match="BOOLEAN TRUE"):
        check("SELECT " + expr, strict_boolean=True)


def test_reports_only_declared_failed_checks():
    with pytest.raises(AirflowException, match="columns fresh, complete$"):
        check(
            "SELECT true AS present, false AS fresh, NULL AS complete",
            expected_columns=["present", "fresh", "complete"],
            strict_boolean=True,
        )
    with pytest.raises(AirflowException, match="columns 2$") as exc:
        check("SELECT true, 'private value' = 'other'")
    assert "private" not in str(exc.value)


@pytest.mark.parametrize("columns", [("fresh", "present"), ("present",), ("present", "x")])
def test_contract_catches_missing_renamed_and_reordered_checks(columns):
    with pytest.raises(AirflowException, match="expected_columns"):
        check("SELECT true AS present, true AS fresh", expected_columns=columns)


@pytest.mark.parametrize("columns", ["value", [], [1], [""], ["a", "a"]])
def test_invalid_expected_columns(columns):
    with pytest.raises(ValueError, match="expected_columns"):
        check("SELECT true", expected_columns=columns)


def test_bad_boolean_setting():
    with pytest.raises(ValueError, match="strict_boolean"):
        check("SELECT true", strict_boolean="false")


def test_failed_checks_and_oversized_xcom_roll_back(tmp_path):
    path = str(tmp_path / "numbers.duckdb")
    hook = DuckDBHook(database=path)
    hook.run("CREATE TABLE nums (n INT)")
    opts = {
        "database": path,
        "transactional": True,
        "do_xcom_push": True,
        "strict_boolean": True,
        "expected_columns": ["valid"],
    }
    insert = "INSERT INTO nums VALUES (1); SELECT "
    with pytest.raises(AirflowException):
        check(insert + "'false' AS valid", **opts)
    with pytest.raises(AirflowException):
        check(insert + "true AS renamed", **opts)
    with pytest.raises(ValueError, match="max_xcom_bytes"):
        check(insert + "true AS valid", max_xcom_bytes=3, **opts)
    assert hook.get_records("FROM nums") == []
    assert check(insert + "true AS valid", max_xcom_bytes=4, **opts) is True
    assert hook.get_records("FROM nums") == [(1,)]
