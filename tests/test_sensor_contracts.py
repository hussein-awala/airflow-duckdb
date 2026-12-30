from __future__ import annotations

import pytest
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.sensors.duckdb import DuckDBSensor


def test_view_wait_checks_columns_then_row_threshold(tmp_path):
    path = tmp_path / "sales.duckdb"
    opts = {"database": str(path), "schema": "sales"}
    task = DuckDBSensor(task_id="ready", view='today"v', required_columns=["id"], min_rows=2, **opts)
    assert not task.poke({})
    assert not path.exists()
    hook = DuckDBHook(database=str(path))
    hook.run('CREATE SCHEMA sales; CREATE VIEW sales.sales."today""v" AS SELECT 1 AS other')
    assert not task.poke({})
    hook.run('CREATE OR REPLACE VIEW sales.sales."today""v" AS SELECT 1 AS id')
    assert not task.poke({})
    hook.run('CREATE OR REPLACE VIEW sales.sales."today""v" AS SELECT range AS id FROM range(2)')
    assert task.poke({})
    assert not DuckDBSensor(task_id="physical", table='today"v', **opts).poke({})


def test_table_waits_for_exact_subset(tmp_path):
    path = str(tmp_path / "data.duckdb")
    hook = DuckDBHook(database=path)
    task = DuckDBSensor(task_id="ready", database=path, table="t", required_columns=("x.y", "Id"))
    hook.run('CREATE TABLE t("x.y" INT, other INT)')
    assert not task.poke({})
    hook.run('ALTER TABLE t ADD COLUMN "Id" INT')
    assert task.poke({})
    assert not DuckDBSensor(task_id="view", database=path, view="t").poke({})


@pytest.mark.parametrize(
    "sql,ready", [("true", True), ("false", False), ("1", False), ("'false'", False), ("NULL", False)]
)
def test_boolean_sensor(sql, ready):
    task = DuckDBSensor(task_id="bool", query=f"SELECT {sql}", strict_boolean=True)
    assert task.poke({}) is ready


def test_sensor_config_and_view_render():
    task = DuckDBSensor(
        task_id="probe", query="SELECT current_setting('threads') = 2", config={"threads": "{{ n }}"}
    )
    task.render_template_fields({"n": 2})
    assert task.poke({})
    view = DuckDBSensor(task_id="v", view="v_{{ n }}")
    view.render_template_fields({"n": 2})
    assert view.view == "v_2"


@pytest.mark.parametrize(
    "options",
    [
        {"view": "v", "table": "t"},
        {"table": "t", "strict_boolean": True},
        {"query": "SELECT TRUE", "strict_boolean": 1},
        {"query": "SELECT 1", "required_columns": ["a"]},
        {"table": "t", "required_columns": "a"},
        {"view": "v", "required_columns": []},
        {"view": "v", "required_columns": [" "]},
    ],
)
def test_sensor_invalid_combinations(options):
    with pytest.raises(ValueError):
        DuckDBSensor(task_id="invalid", **options)
