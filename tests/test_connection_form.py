from __future__ import annotations

import json

from airflow.providers_manager import ProvidersManager
from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.provider import get_provider_info


def test_airflow_discovers_the_duckdb_connection_form():
    manager = ProvidersManager()
    form = manager.field_behaviours["duckdb"]
    assert form["relabeling"]["password"] == "MotherDuck token"
    assert form["relabeling"]["host"] == "Database path or MotherDuck URI"
    assert set(form["hidden_fields"]) == {"schema", "port", "login"}
    assert json.loads(form["placeholders"]["extra"]) == {"config": {"threads": 2}}


def test_declarative_form_and_hook_are_equivalent_and_independent():
    config = get_provider_info()["connection-types"][0]
    assert config["hook-name"] == "DuckDB"
    info = config["ui-field-behaviour"]
    form = DuckDBHook.get_ui_field_behaviour()
    assert info.pop("hidden-fields") == form.pop("hidden_fields")
    assert info == form
    form["placeholders"].clear()
    assert "host" in info["placeholders"]
    assert "host" in DuckDBHook.get_ui_field_behaviour()["placeholders"]
