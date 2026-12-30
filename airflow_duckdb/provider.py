"""Airflow discovers this metadata without importing optional drivers."""

from __future__ import annotations

from importlib.metadata import version


def connection_fields():
    """Build fresh dictionaries because Airflow normalizes placeholders in place."""
    return {
        "hidden-fields": ["login", "port", "schema"],
        "relabeling": {"host": "Database path or MotherDuck URI", "password": "MotherDuck token"},
        "placeholders": {
            "host": "/data/warehouse.duckdb or md:warehouse",
            "extra": '{"config": {"threads": 2}}',
        },
    }


def get_provider_info():
    return {
        "package-name": "airflow-duckdb",
        "name": "DuckDB",
        "description": "Run DuckDB SQL on an Airflow worker or in a Kubernetes pod.",
        "versions": [version("airflow-duckdb")],
        "task-decorators": [{"name": "duckdb", "class-name": "airflow_duckdb.decorators.duckdb.duckdb_task"}],
        "connection-types": [
            {
                "connection-type": "duckdb",
                "hook-class-name": "airflow_duckdb.hooks.duckdb.DuckDBHook",
                "hook-name": "DuckDB",
                "ui-field-behaviour": connection_fields(),
            }
        ],
    }
