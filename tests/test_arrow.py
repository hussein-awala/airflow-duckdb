from __future__ import annotations

import sys
from decimal import Decimal
from unittest.mock import patch

import pyarrow as pa
import pytest
from airflow_duckdb.hooks.duckdb import DuckDBHook


def test_arrow_stream_preserves_types_and_parameters():
    sql = """
    SELECT i AS id, CASE WHEN i > 0 THEN 123456789.123456789::DECIMAL(20,9) END AS amount
    FROM range($n) t(i) ORDER BY i
    """
    with DuckDBHook().get_arrow_batches(sql, {"n": 5}, batch_size=2) as reader:
        assert isinstance(reader, pa.RecordBatchReader)
        assert reader.schema.names == ["id", "amount"]
        assert reader.schema.field("amount").type == pa.decimal128(20, 9)
        batches = list(reader)
    assert [len(batch) for batch in batches] == [2, 2, 1]
    assert batches[0].column("amount").to_pylist() == [None, Decimal("123456789.123456789")]


def test_empty_result_keeps_schema():
    with DuckDBHook().get_arrow_batches("FROM range(?)", [0]) as reader:
        assert reader.schema.names == ["range"]
        assert list(reader) == []


@pytest.mark.parametrize("fail", [False, True])
def test_early_close_releases_file(tmp_path, fail):
    path = str(tmp_path / "arrow.duckdb")
    hook = DuckDBHook(database=path)
    hook.run("CREATE TABLE nums AS FROM range(1000)")
    try:
        with DuckDBHook(database=path, read_only=True).get_arrow_batches(
            "FROM nums", batch_size=10
        ) as reader:
            assert next(reader).num_rows == 10
            if fail:
                raise RuntimeError("consumer stopped")
    except RuntimeError as err:
        assert fail and str(err) == "consumer stopped"
    hook.run("DROP TABLE nums")


@pytest.mark.parametrize("sql", ["-- empty", "SELECT 1; SELECT 2", "CREATE TABLE nums(n INT)"])
def test_only_selects_are_accepted(sql):
    with pytest.raises(ValueError, match="one SELECT"), DuckDBHook().get_arrow_batches(sql):
        pytest.fail("unexpected reader")


def test_optional_dependency_error_and_size_validation():
    hook = DuckDBHook()
    with patch.object(hook, "get_conn") as connect, patch.dict(sys.modules, {"pyarrow": None}):
        with (
            pytest.raises(ValueError, match="batch_size"),
            hook.get_arrow_batches("SELECT 1", batch_size=False),
        ):
            pytest.fail("invalid size")
        with pytest.raises(ModuleNotFoundError, match="local,arrow"), hook.get_arrow_batches("SELECT 1"):
            pytest.fail("pyarrow should be unavailable")
        connect.assert_not_called()
