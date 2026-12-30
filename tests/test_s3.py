from __future__ import annotations

from unittest.mock import Mock, patch

import kubernetes.client as k8s
import pytest
from airflow.providers.cncf.kubernetes.callbacks import KubernetesPodOperatorCallback
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret
from airflow_duckdb.operators.duckdb import DuckDBPodOperator, S3FSConfig


def test_workload_identity_and_region_only():
    task = DuckDBPodOperator(
        task_id="test", query="SELECT 1", s3_fs_config=S3FSConfig(region="eu-west-1", url_style="vhost")
    )
    with patch.object(KubernetesPodOperator, "execute"):
        task.execute(context={})
    assert not task.secrets
    assert "PROVIDER credential_chain" in task.arguments[-1]
    assert "REGION 'eu-west-1'" in task.arguments[-1]
    assert "URL_STYLE 'vhost'" in task.arguments[-1]


def test_existing_secret_dry_run(capsys):
    task = DuckDBPodOperator(
        task_id="test",
        query="SELECT 123",
        namespace="analytics",
        s3_fs_config=S3FSConfig(secret_name="{{ params.secret }}", endpoint="minio:9000", use_ssl=False),
    )
    task.render_template_fields({"params": {"secret": "warehouse-aws"}})
    task.dry_run()
    manifest = capsys.readouterr().out
    for value in ["warehouse-aws", "SELECT 123", "minio:9000", "USE_SSL false"]:
        assert value in manifest
    assert not task.secrets


def test_configuration_literals():
    config = S3FSConfig(endpoint="name's-endpoint", region="dev'region")
    assert "ENDPOINT 'name''s-endpoint'" in config.setup_sql()
    assert "REGION 'dev''region'" in config.setup_sql()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"access_key_id": "id"},
        {"secret_access_key": "password"},
        {"session_token": "temporary"},
        {"secret_name": "secret", "access_key_id": "id", "secret_access_key": "password"},
        {"secret_name": ""},
        {"url_style": "custom"},
        {"use_ssl": "false"},
    ],
)
def test_invalid_config_fails_before_launch(kwargs):
    task = DuckDBPodOperator(task_id="test", query="SELECT 1", s3_fs_config=S3FSConfig(**kwargs))
    with patch.object(KubernetesPodOperator, "execute") as launch, pytest.raises(ValueError):
        task.execute(context={})
    launch.assert_not_called()


@pytest.mark.parametrize("failure", [None, "create", "launch", "patch"])
def test_ephemeral_secret_lifecycle(failure):
    client = Mock()
    pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="pod", uid="uid", namespace="from-template"))
    secrets = [Secret("env", None, secret="other")]
    callbacks = [KubernetesPodOperatorCallback]
    config = S3FSConfig(
        access_key_id="test-id", secret_access_key="test-key", session_token="{{ params.token }}"
    )
    task = DuckDBPodOperator(
        task_id="test", query="SELECT 1", s3_fs_config=config, secrets=secrets, callbacks=callbacks
    )
    task.render_template_fields({"params": {"token": "test-token"}})

    def launch(context):
        assert len(task.callbacks) == len(task.secrets) == 2
        credentials, callback = task.callbacks
        assert callback is KubernetesPodOperatorCallback
        if failure == "create":
            client.create_namespaced_secret.side_effect = RuntimeError("create")
        credentials.on_pod_manifest_created(pod_request=pod, client=client)
        namespace, secret = client.create_namespaced_secret.call_args.args
        assert namespace == "from-template"
        assert task.secrets[-1].secret == secret.metadata.name
        assert secret.string_data == {
            "AWS_ACCESS_KEY_ID": "test-id",
            "AWS_SECRET_ACCESS_KEY": "test-key",
            "AWS_SESSION_TOKEN": "test-token",
        }
        for value in secret.string_data.values():
            assert value not in str(task.arguments) and value not in repr(config)
        if failure == "launch":
            raise RuntimeError("launch")
        if failure == "patch":
            client.patch_namespaced_secret.side_effect = RuntimeError("patch")
        credentials.on_pod_creation(pod=pod, client=client)
        patch_args = client.patch_namespaced_secret.call_args.kwargs
        assert patch_args["name"] == secret.metadata.name
        assert patch_args["body"].metadata.owner_references[0].uid == "uid"

    with patch.object(KubernetesPodOperator, "execute", side_effect=launch):
        if failure:
            with pytest.raises(RuntimeError, match=failure):
                task.execute(context={})
        else:
            task.execute(context={})
    if failure in ("launch", "patch"):
        client.delete_namespaced_secret.assert_called_once_with(
            name=client.create_namespaced_secret.call_args.args[1].metadata.name, namespace="from-template"
        )
    else:
        client.delete_namespaced_secret.assert_not_called()
    assert task.callbacks == callbacks and len(callbacks) == 1
    assert task.secrets == secrets and len(secrets) == 1


def test_deferrable_provider_creates_and_owns_secret_before_deferring():
    task = DuckDBPodOperator(
        task_id="test",
        namespace="analytics",
        query="SELECT 1",
        deferrable=True,
        s3_fs_config=S3FSConfig(access_key_id="test-id", secret_access_key="test-key"),
    )
    client = Mock()
    pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="pod", uid="uid", namespace="analytics"))
    build = task.build_pod_request_obj
    with (
        patch.object(KubernetesPodOperator, "client", client),
        patch.object(task, "build_pod_request_obj", side_effect=lambda context: build(dry_run=True)),
        patch.object(task, "get_or_create_pod", return_value=pod),
        patch.object(task, "find_pod", return_value=pod),
        patch.object(task, "invoke_defer_method") as defer,
    ):
        task.execute(context={"ti": Mock()})
    defer.assert_called_once()
    request = task.pod_request_obj.spec.containers[0]
    assert (
        request.env_from[0].secret_ref.name == client.create_namespaced_secret.call_args.args[1].metadata.name
    )
    assert "test-key" not in str(request)
    client.patch_namespaced_secret.assert_called_once()
    client.delete_namespaced_secret.assert_not_called()
