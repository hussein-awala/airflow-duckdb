"""Run only against a disposable Kind cluster with an explicitly supplied kubeconfig."""

from __future__ import annotations

import os
import time
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from airflow.exceptions import AirflowException
from airflow_duckdb.operators.duckdb import DuckDBPodOperator, S3FSConfig
from kubernetes import client, config


@pytest.fixture
def cluster():
    path = os.environ["KUBECONFIG"]
    _, current = config.list_kube_config_contexts(config_file=path)
    assert current["name"].startswith("kind-duckdb-"), "Requires a disposable kind-duckdb-* context"
    with config.new_client_from_config(config_file=path) as connection:
        api = client.CoreV1Api(connection)
        namespace = f"duckdb-{uuid4().hex[:12]}"
        api.create_namespace(client.V1Namespace(metadata=client.V1ObjectMeta(name=namespace)))
        try:
            yield api, namespace
        finally:
            api.delete_namespace(namespace)


def operator(namespace, query, **kwargs):
    return DuckDBPodOperator(
        task_id="test",
        namespace=namespace,
        query=query,
        image="airflow-duckdb:codex-test",
        image_pull_policy="Never",
        kubernetes_conn_id=None,
        config_file=os.environ["KUBECONFIG"],
        get_logs=False,
        reattach_on_restart=False,
        startup_timeout_seconds=100,
        termination_grace_period=1,
        **kwargs,
    )


def context(attempt):
    ti = Mock(dag_id="kind", task_id="test", map_index=-1, try_number=attempt)
    return {"ti": ti, "run_id": "integration", "dag": SimpleNamespace()}


def wait_for_cleanup(api, namespace):
    for _ in range(60):
        if not api.list_namespaced_pod(namespace).items and not any(
            s.metadata.name.startswith("duckdb-secret-") for s in api.list_namespaced_secret(namespace).items
        ):
            return
        time.sleep(1)
    pytest.fail("Pod or temporary DuckDB Secret was left behind")


def test_failure_retry_xcom_and_secret_cleanup(cluster):
    api, namespace = cluster
    task = operator(
        namespace,
        "SELECT error('expected SQL failure')",
        s3_fs_config=S3FSConfig(access_key_id="testing", secret_access_key="test-key", region="us-east-1"),
        do_xcom_push=True,
    )
    with pytest.raises(AirflowException):
        task.execute(context=context(1))
    first = task.pod_request_obj.spec.containers[0].env_from[0].secret_ref.name
    wait_for_cleanup(api, namespace)
    task.query = "SELECT 42 AS total, $$a; $(LABEL)$$ AS text_value"
    assert task.execute(context=context(2)) == [{"total": 42, "text_value": "a; $(LABEL)"}]
    assert task.pod_request_obj.spec.containers[0].env_from[0].secret_ref.name != first
    wait_for_cleanup(api, namespace)


def test_kill_deletes_running_pod(cluster):
    api, namespace = cluster
    task = operator(namespace, "SELECT 1", cmds=["sleep"], arguments=["120"])
    request = task.build_pod_request_obj()
    request.spec.containers[0].args = ["120"]
    task.pod = api.create_namespaced_pod(namespace, request)
    for _ in range(60):
        if api.read_namespaced_pod(task.pod.metadata.name, namespace).status.phase == "Running":
            break
        time.sleep(1)
    else:
        pytest.fail("Pod never reached Running")
    task.on_kill()
    wait_for_cleanup(api, namespace)
