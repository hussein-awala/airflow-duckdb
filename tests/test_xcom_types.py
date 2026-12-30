from __future__ import annotations

import json
from datetime import date
from decimal import Decimal

import pytest
from airflow.sdk.bases.xcom import BaseXCom
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.local import DuckDBOperator


def execute(query, **options):
    return DuckDBOperator(task_id="result", do_xcom_push=True, query=query, **options).execute(context={})


def test_portable_results_survive_sdk_serialization():
    rows = execute(
        """
        SET TimeZone = 'UTC';
        SELECT
            TIMESTAMPTZ '2026-01-02 12:00:00+00' AS moment,
            TIME '10:30:00' AS clock,
            123456789.123456789::DECIMAL(22,9) AS amount,
            UUID 'c001cafe-beef-41ea-8556-734b0a896123' AS id,
            struct_pack(days := [DATE '2026-01-01', NULL], data := from_hex('ff00')) AS detail
        """,
        xcom_format="json",
    )
    assert rows == [
        {
            "moment": "2026-01-02T12:00:00+00:00",
            "clock": "10:30:00",
            "amount": "123456789.123456789",
            "id": "c001cafe-beef-41ea-8556-734b0a896123",
            "detail": {"days": ["2026-01-01", None], "data": "/wA="},
        }
    ]
    assert json.loads(json.dumps(BaseXCom.serialize_value(rows))) == rows


def test_native_types_and_sdk_size_budget():
    query = "SELECT DATE '2026-01-01' AS d, 1.25::DECIMAL(3,2) AS n"
    rows = execute(query)
    assert rows == [{"d": date(2026, 1, 1), "n": Decimal("1.25")}]
    size = len(json.dumps(BaseXCom.serialize_value(rows), ensure_ascii=False).encode())
    assert execute(query, max_xcom_bytes=size) == rows
    with pytest.raises(ValueError, match="max_xcom_bytes"):
        execute(query, max_xcom_bytes=size - 1)


@pytest.mark.parametrize("expr", ["from_hex('ff00')", "'NaN'::DOUBLE", "'Infinity'::DOUBLE"])
def test_failed_serialization_rolls_back(tmp_path, expr):
    path = str(tmp_path / "ledger.duckdb")
    hook = DuckDBHook(database=path)
    hook.run("CREATE TABLE t(n INT)")
    with pytest.raises(ValueError, match="serialized"):
        execute(f"INSERT INTO t VALUES (1); SELECT {expr} AS v", transactional=True, database=path)
    assert hook.get_first("FROM t") is None


def test_custom_backend_can_handle_native_bytes_with_preflight_disabled():
    assert execute("SELECT from_hex('ff00') AS data", max_xcom_bytes=None) == [{"data": b"\xff\x00"}]


def test_json_mode_rejects_non_string_map_keys_and_non_finite_numbers():
    with pytest.raises(ValueError, match="string keys"):
        execute("SELECT MAP {1: 'one'} AS lookup", xcom_format="json")
    with pytest.raises(ValueError, match="serialized"):
        execute("SELECT 'NaN'::DOUBLE AS n", xcom_format="json", max_xcom_bytes=None)
    with pytest.raises(ValueError, match="xcom_format"):
        execute("SELECT 1", xcom_format="invalid")
