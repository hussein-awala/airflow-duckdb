from __future__ import annotations

import gzip
from decimal import Decimal

import duckdb
import pytest
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.import_file import DuckDBImportOperator

TYPES = {"code": "VARCHAR", "amount": "DECIMAL(9,2)"}


def load(path, types=TYPES, mode="create"):
    return DuckDBImportOperator(
        task_id="load",
        database=str(path.parent / "orders.db"),
        table="orders",
        mode=mode,
        source=str(path),
        column_types=types,
    ).execute(context={})


def test_csv_types_follow_column_names_and_preserve_unlisted_fields(tmp_path):
    source = tmp_path / "orders.csv.gz"
    source.write_bytes(gzip.compress(b"amount,code,note\n6.45,00012,first\n"))
    load(source)
    source.write_bytes(gzip.compress(b"note,code,amount\nnext,00031,2.50\n"))
    load(source, mode="append")
    hook = DuckDBHook(database=str(tmp_path / "orders.db"))
    assert hook.get_records("SELECT code, amount, note FROM orders ORDER BY code") == [
        ("00012", Decimal("6.45"), "first"),
        ("00031", Decimal("2.50"), "next"),
    ]


@pytest.mark.parametrize("ext", ["json", "jsonl", "ndjson"])
def test_empty_json_schema_and_projected_append(tmp_path, ext):
    path = tmp_path / f"orders.{ext}"
    path.write_text("[]" if ext == "json" else "")
    assert load(path)["rows"] == 0
    hook = DuckDBHook(database=str(tmp_path / "orders.db"))
    assert [row[:2] for row in hook.get_records("DESCRIBE orders")] == list(TYPES.items())
    data = '{"code":"00012","amount":6.45,"extra":42}'
    path.write_text("[" + data + "]" if ext == "json" else data)
    assert load(path, mode="append")["rows"] == 1
    assert hook.get_first("FROM orders") == ("00012", Decimal("6.45"))


def test_bad_value_rolls_back_replacement(tmp_path):
    path = tmp_path / "data.csv"
    path.write_text("code,amount\nabc,5.25\n")
    load(path)
    path.write_text("code,amount\ninvalid,xyz\n")
    with pytest.raises(duckdb.Error):
        load(path, mode="replace")
    assert DuckDBHook(database=str(tmp_path / "orders.db")).get_first("FROM orders") == (
        "abc",
        Decimal("5.25"),
    )


@pytest.mark.parametrize("types", [{}, [], {"": "INT"}, {"a": ""}, {"a": 123}, {1: "INT"}])
def test_bad_type_mapping_rejected_before_connection(tmp_path, types):
    with pytest.raises(ValueError, match="column_types"):
        load(tmp_path / "missing.csv", types)
    assert not (tmp_path / "orders.db").exists()


def test_parquet_uses_its_own_types(tmp_path):
    with pytest.raises(ValueError, match="Parquet"):
        load(tmp_path / "missing.parquet")
