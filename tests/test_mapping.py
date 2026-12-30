from __future__ import annotations

import runpy
from pathlib import Path

from airflow.sdk import DAG


def test_mapping_dependencies():
    path = Path(__file__).parents[1] / "examples" / "local" / "mapped.py"
    dag = runpy.run_path(str(path))["summaries"].operator.dag
    assert isinstance(dag, DAG)
    assert dag.dag_id == "duckdb_mapped"
    assert dag.get_task("summarize").upstream_task_ids == {"partitions"}
    assert dag.get_task("combine").upstream_task_ids == {"summarize"}
    assert dag.get_task("verify").upstream_task_ids == {"combine"}
