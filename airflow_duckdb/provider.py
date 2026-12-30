"""Airflow discovers this metadata without importing optional drivers."""

from __future__ import annotations

from importlib.metadata import version


def get_provider_info():
    return {
        "package-name": "airflow-duckdb",
        "name": "DuckDB",
        "description": "Run DuckDB SQL on an Airflow worker or in a Kubernetes pod.",
        "versions": [version("airflow-duckdb")],
        "task-decorators": [{"name": "duckdb", "class-name": "airflow_duckdb.decorators.duckdb.duckdb_task"}],
        "connection-types": [
            {"connection-type": "duckdb", "hook-class-name": "airflow_duckdb.hooks.duckdb.DuckDBHook"}
        ],
    }
