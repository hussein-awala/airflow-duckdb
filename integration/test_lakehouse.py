"""Write native table metadata with independent engines, then read the snapshots with DuckDB."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
from airflow.sdk import DAG
from airflow_duckdb import sql
from airflow_duckdb.operators.duckdb import DuckDBPodOperator
from airflow_duckdb.storage import AzureBlobConfig, GCSConfig
from deltalake import write_deltalake
from pyiceberg.catalog.sql import SqlCatalog

CLI = Path(sys.executable).with_name("duckdb")


def test_compare_snapshots(tmp_path, monkeypatch):
    data = pa.table({"id": [1, 2], "amount": [10, 32]})
    delta = tmp_path / "events"
    write_deltalake(str(delta), data)
    catalog = SqlCatalog("local", uri="sqlite:///:memory:", warehouse=tmp_path.as_uri())
    catalog.create_namespace("demo")
    table = catalog.create_table("demo.events", schema=data.schema)
    table.append(data)
    monkeypatch.setattr(sql, "XCOM_PATH", "return.json")
    examples = Path(__file__).parents[1] / "examples" / "lakehouse"
    with DAG("snapshots", template_searchpath=[str(examples)]) as dag:
        task = DuckDBPodOperator(
            task_id="compare",
            query="compare.sql",
            extensions=("iceberg", "delta"),
            do_xcom_push=True,
        )
    task.render_template_fields(
        {"params": {"delta_dir": str(delta), "iceberg_metadata": table.metadata_location}},
        jinja_env=dag.get_template_env(),
    )
    with task._pod_options():
        subprocess.run(
            [CLI, "-bail", *task.arguments], cwd=tmp_path, env={"HOME": str(tmp_path)}, check=True, timeout=60
        )
    assert json.loads((tmp_path / "return.json").read_text()) == [{"delta_total": 42, "iceberg_total": 42}]


def test_cloud_secrets(tmp_path):
    setup = (
        AzureBlobConfig(account_name="examplestore").setup_sql() + GCSConfig(secret_name="gcs").setup_sql()
    )
    result = subprocess.run(
        [CLI, "-bail", "-json", "-s", setup + "SELECT type FROM duckdb_secrets() ORDER BY type;"],
        cwd=tmp_path,
        env={"HOME": str(tmp_path), "GCS_KEY_ID": "test", "GCS_SECRET": "fake-secret"},
        check=True,
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert "fake-secret" not in result.stdout + result.stderr
    assert '"type":"azure"' in result.stdout
    assert '"type":"gcs"' in result.stdout
