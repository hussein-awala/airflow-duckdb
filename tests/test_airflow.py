from __future__ import annotations

import runpy
from pathlib import Path
from unittest.mock import patch

import pytest
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG
from airflow_duckdb.operators.duckdb import DuckDBPodOperator, S3FSConfig


@pytest.mark.parametrize("number", range(1, 5))
def test_example_dag(number):
    path = Path(__file__).parents[1] / "examples" / f"example{number}" / "duckdb.py"
    dag = runpy.run_path(str(path))["dag"]
    assert isinstance(dag, DAG)
    assert dag.dag_id == f"duckdb_example{number}"
    task = dag.get_task("duckdb_task")
    assert isinstance(task, DuckDBPodOperator)
    assert (path.parent / task.query).is_file()
    if number == 4:
        assert task.downstream_task_ids == {"process_flights"}


def test_templates(tmp_path):
    (tmp_path / "example.sql.j2").write_text("SELECT {{ params.answer }}")
    with DAG("test_render", template_searchpath=[str(tmp_path)]) as dag:
        task = DuckDBPodOperator(
            task_id="query",
            query="example.sql.j2",
            namespace="{{ params.ns }}",
            s3_fs_config=S3FSConfig(endpoint="{{ params.host }}", region="{{ params.region }}"),
        )
    task.render_template_fields(
        {"params": {"answer": 42, "ns": "analytics", "host": "minio", "region": "eu-west-1"}},
        jinja_env=dag.get_template_env(),
    )
    assert task.query == "SELECT 42"
    assert task.namespace == "analytics"
    assert task.s3_fs_config == S3FSConfig(endpoint="minio", region="eu-west-1")


def test_delegates_to_provider():
    task = DuckDBPodOperator(task_id="query", query="SELECT 42", image="custom", deferrable=True)
    with patch.object(KubernetesPodOperator, "execute", return_value="result") as execute:
        assert task.execute(context={}) == "result"
    execute.assert_called_once_with({})
    assert task.image == "custom"
    assert task.deferrable
    assert task.arguments == ["-s", "SELECT 42"]
