from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from airflow.exceptions import AirflowException
from airflow.sdk import DAG, Asset
from airflow_duckdb.decorators.duckdb import duckdb_task
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.check import DuckDBCheckOperator
from airflow_duckdb.operators.local import DuckDBOperator
from airflow_duckdb.sensors.duckdb import DuckDBSensor


@pytest.mark.parametrize(
    "query", ["SELECT false", "SELECT true, NULL", "SELECT 0", "FROM range(2)", "FROM range(0)"]
)
def test_failed_checks(query):
    with pytest.raises(AirflowException):
        DuckDBCheckOperator(task_id="check", query=query).execute(context={})


def test_check_can_publish_a_boolean():
    task = DuckDBCheckOperator(
        task_id="check", query="SELECT $n > 0, true", parameters={"n": 1}, do_xcom_push=True
    )
    assert task.execute(context={}) is True


def test_sensor_releases_connection_between_pokes(tmp_path):
    db = str(tmp_path / "test.duckdb")
    sensor = DuckDBSensor(task_id="table", database=db, table="x", mode="reschedule")
    assert not sensor.poke({})
    DuckDBHook(database=db).run("CREATE TABLE x AS SELECT 1 n")
    assert sensor.poke({})
    assert DuckDBSensor(
        task_id="sql", database=db, query="SELECT count(*) FROM x WHERE n=?", parameters=[1]
    ).poke({})
    assert not DuckDBSensor(task_id="null", query="SELECT NULL").poke({})
    files = DuckDBSensor(task_id="file", file_pattern=str(tmp_path / "*.csv"))
    assert not files.poke({})
    (tmp_path / "new.csv").write_text("a\n1\n")
    assert files.poke({})


def test_sensor_target_validation():
    with pytest.raises(ValueError):
        DuckDBSensor(task_id="both", table="x", query="SELECT true")


def test_profile_asset_metadata():
    asset = Asset("duckdb://demo/summary")
    event = SimpleNamespace(extra={"source": "test"})
    task = DuckDBOperator(
        task_id="profile",
        query="SELECT sum(i) AS total FROM range(100) t(i)",
        profile=True,
        outlets=[asset],
        do_xcom_push=True,
    )
    events = MagicMock()
    events.__getitem__.return_value = event
    assert task.execute(context={"outlet_events": events}) == [{"total": 4950}]
    events.__getitem__.assert_called_once_with(asset)
    metrics = event.extra["duckdb"]
    assert metrics["latency_seconds"] >= 0
    assert metrics["peak_memory_bytes"] >= 0
    assert "SELECT" not in str(metrics)
    assert event.extra["source"] == "test"


def test_decorated_query_rendered_at_execution(tmp_path):
    (tmp_path / "q.sql").write_text("SELECT {{ params.answer }} AS n")
    with DAG("test_duckdb", schedule=None, template_searchpath=[str(tmp_path)]) as dag:

        @duckdb_task
        def compute(path):
            return path

        output = compute("q.sql")
    assert dag.get_task("compute") is output.operator
    assert output.operator.execute(context={"params": {"answer": 42}}) == [{"n": 42}]


def test_decorated_function_must_return_sql():
    @duckdb_task
    def invalid():
        return None

    with pytest.raises(TypeError, match="SQL"):
        invalid().operator.execute(context={})
