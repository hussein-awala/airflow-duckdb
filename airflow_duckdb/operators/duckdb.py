from __future__ import annotations

from dataclasses import dataclass, field
from typing import ClassVar
from uuid import uuid4

import kubernetes.client as k8s
from airflow.providers.cncf.kubernetes.callbacks import KubernetesPodOperatorCallback
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret

from airflow_duckdb.sql import cli_arguments, prepare_query


@dataclass(kw_only=True)
class S3FSConfig:
    """S3 Filesystem configuration."""

    template_fields: ClassVar = ("endpoint", "access_key_id", "secret_access_key", "region")

    endpoint: str | None = None
    access_key_id: str | None = field(default=None, repr=False)
    secret_access_key: str | None = field(default=None, repr=False)
    region: str | None = None
    use_ssl: bool = True


class DuckDBPodOperator(KubernetesPodOperator):
    """Runs a task using a KubernetesPodOperator with the DuckDB image."""

    template_fields = (
        *KubernetesPodOperator.template_fields,
        "query",
        "s3_fs_config",
        "database",
        "memory_limit",
        "temp_directory",
    )
    template_ext = (*KubernetesPodOperator.template_ext, ".sql", ".sql.j2")
    template_fields_renderers = {**KubernetesPodOperator.template_fields_renderers, "query": "sql"}

    def __init__(
        self,
        query: str,
        s3_fs_config: S3FSConfig | None = None,
        image: str = "ghcr.io/hussein-awala/airflow-duckdb:latest",
        name: str = "duckdb",
        *,
        database: str | None = None,
        read_only: bool = False,
        threads: int | None = None,
        memory_limit: str | None = None,
        temp_directory: str | None = None,
        xcom_limit: int | None = None,
        **kwargs,
    ):
        self.database = database
        self.read_only = read_only
        self.threads = threads
        self.memory_limit = memory_limit
        self.temp_directory = temp_directory
        self.xcom_limit = xcom_limit
        self.query = query
        self.s3_fs_config = s3_fs_config
        super().__init__(
            image=image,
            name=name,
            **kwargs,
        )

    def _create_k8s_secret(self, *, namespace: str, secret_data: dict[str, str]) -> str:
        """Create a Kubernetes secret."""

        secret = k8s.V1Secret(
            metadata=k8s.V1ObjectMeta(
                name=f"duckdb-secret-{uuid4().hex}",
                labels=self.labels,
                annotations=self.annotations,
            ),
            type="Opaque",
            string_data=secret_data,
        )
        self.client.create_namespaced_secret(namespace, secret)
        return secret.metadata.name

    def execute(self, context):
        """Execute the operator."""
        query = prepare_query(self.query, push=self.do_xcom_push, xcom_limit=self.xcom_limit)
        pre_execution = []
        secret_data = {}
        if self.s3_fs_config:
            # if S3 filesystem is configured, we will load the S3 filesystem and set the configurations
            pre_execution.extend(
                [
                    "LOAD httpfs;",
                    "LOAD aws;",
                    "CALL load_aws_credentials();",
                    "SET s3_url_style='path';",
                ]
            )
            # set the S3 filesystem configurations from the S3FSConfig
            # (useful for local development with MinIO)
            if self.s3_fs_config.endpoint:
                pre_execution.append(f"SET s3_endpoint = '{self.s3_fs_config.endpoint}';")
            pre_execution.append(f"SET s3_use_ssl = {'true' if self.s3_fs_config.use_ssl else 'false'};")
            if self.s3_fs_config.access_key_id:
                secret_data["AWS_ACCESS_KEY_ID"] = self.s3_fs_config.access_key_id
            if self.s3_fs_config.secret_access_key:
                secret_data["AWS_SECRET_ACCESS_KEY"] = self.s3_fs_config.secret_access_key
            if self.s3_fs_config.region:
                secret_data["AWS_REGION"] = self.s3_fs_config.region
        self.arguments = cli_arguments(
            "\n".join([*pre_execution, query]),
            database=self.database,
            read_only=self.read_only,
            threads=self.threads,
            memory_limit=self.memory_limit,
            temp_directory=self.temp_directory,
        )
        if secret_data:
            secret_namespace = (
                self.namespace or self.hook.get_namespace() or self._incluster_namespace or "default"
            )
            secret_name = self._create_k8s_secret(namespace=secret_namespace, secret_data=secret_data)
            self.secrets = [*self.secrets, Secret("env", None, secret=secret_name)]

            class SecretOwner(KubernetesPodOperatorCallback):
                @staticmethod
                def on_pod_creation(*, pod: k8s.V1Pod, client: k8s.CoreV1Api, **kwargs) -> None:
                    owner = k8s.V1OwnerReference(
                        api_version="v1", kind="Pod", name=pod.metadata.name, uid=pod.metadata.uid
                    )
                    client.patch_namespaced_secret(
                        name=secret_name,
                        namespace=secret_namespace,
                        body=k8s.V1Secret(metadata=k8s.V1ObjectMeta(owner_references=[owner])),
                    )

            self.callbacks = [SecretOwner, *self.callbacks]
        return super().execute(context)
