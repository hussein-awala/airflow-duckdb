from __future__ import annotations

import pytest
from airflow_duckdb.operators.duckdb import DuckDBPodOperator
from airflow_duckdb.s3 import S3FSConfig
from airflow_duckdb.storage import AzureBlobConfig, GCSConfig, load_extensions


def test_pinned_cli_and_override():
    default = DuckDBPodOperator(task_id="basic", query="SELECT 1")
    assert "@sha256:" in default.image
    assert default.cmds == ["/duckdb", "-bail"]
    custom = DuckDBPodOperator(task_id="custom", query="SELECT 1", image="local:1")
    assert not custom.cmds


def test_storage_configs_are_isolated():
    gcs = GCSConfig(secret_name="{{ params.gcs }}")
    azure = AzureBlobConfig(account_name="{{ params.account }}", secret_name="azure")
    task = DuckDBPodOperator(
        task_id="cloud", query="SELECT 1", gcs=gcs, azure=azure, s3_fs_config=S3FSConfig(secret_name="aws")
    )
    task.render_template_fields({"params": {"gcs": "bucket-access", "account": "examplestore"}})
    with task._pod_options():
        assert [s.secret for s in task.secrets] == ["aws", "azure", "bucket-access"]
        assert "bucket-access" not in task.arguments[-1]
        assert "ACCOUNT_NAME 'examplestore'" in task.arguments[-1]
        assert "getenv('GCS_SECRET')" in task.arguments[-1]
    assert not task.secrets
    assert gcs.secret_name == "{{ params.gcs }}"
    assert azure.account_name == "{{ params.account }}"


def test_invalid_storage_config():
    with pytest.raises(ValueError):
        AzureBlobConfig(account_name=" ").setup_sql()
    with pytest.raises(ValueError):
        GCSConfig(secret_name="").setup_sql()
    with pytest.raises(ValueError):
        load_extensions(("unknown",))
    assert load_extensions(("delta", "delta")).count("LOAD delta;") == 1
