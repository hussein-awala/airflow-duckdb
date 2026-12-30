from __future__ import annotations

import runpy
from pathlib import Path
from unittest.mock import patch

from airflow_duckdb.hooks.duckdb import DuckDBHook


def test_connection_dag_defers_lookups_until_execution():
    path = Path(__file__).parents[1] / "examples" / "local" / "connection.py"
    with patch.object(DuckDBHook, "get_connection") as lookup:
        dag = runpy.run_path(str(path))["dag"]
        lookup.assert_not_called()
    assert {task.duckdb_conn_id for task in dag.tasks} == {"duckdb_demo"}
    assert dag.get_task("load").transactional
    assert dag.get_task("ready").upstream_task_ids == {"load"}
    assert dag.get_task("verify").upstream_task_ids == {"ready"}
    assert dag.get_task("verify").read_only
