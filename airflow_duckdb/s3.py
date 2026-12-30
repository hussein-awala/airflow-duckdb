"""DuckDB S3 configuration and ephemeral Kubernetes credentials."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import ClassVar
from uuid import uuid4

import kubernetes.client as k8s
from airflow.providers.cncf.kubernetes.callbacks import KubernetesPodOperatorCallback

from airflow_duckdb.sql import literal


@dataclass(kw_only=True)
class S3FSConfig:
    """Use workload identity, an existing Secret or an ephemeral key pair."""

    template_fields: ClassVar = (
        "endpoint",
        "access_key_id",
        "secret_access_key",
        "session_token",
        "region",
        "secret_name",
    )

    endpoint: str | None = None
    access_key_id: str | None = field(default=None, repr=False)
    secret_access_key: str | None = field(default=None, repr=False)
    session_token: str | None = field(default=None, repr=False)
    region: str | None = None
    use_ssl: bool = True
    url_style: str = "path"
    secret_name: str | None = None

    def credentials(self) -> dict[str, str]:
        """Validate rendered inputs before creating any objects in the cluster."""
        if self.secret_name is not None and not self.secret_name.strip():
            raise ValueError("secret_name cannot be empty")
        if self.access_key_id is None and self.secret_access_key is None and self.session_token is None:
            return {}
        if self.secret_name:
            raise ValueError("Cannot combine secret_name with explicit credentials")
        if not self.access_key_id or not self.secret_access_key:
            raise ValueError("Both access_key_id and secret_access_key are required")
        data = {"AWS_ACCESS_KEY_ID": self.access_key_id, "AWS_SECRET_ACCESS_KEY": self.secret_access_key}
        if self.session_token:
            data["AWS_SESSION_TOKEN"] = self.session_token
        return data

    def setup_sql(self) -> str:
        """Read credentials via the AWS SDK in the pod. Only configuration belongs in SQL."""
        if self.url_style not in ("path", "vhost"):
            raise ValueError("url_style must be path or vhost")
        if not isinstance(self.use_ssl, bool):
            raise ValueError("use_ssl must be a boolean")
        options = [
            "TYPE s3",
            "PROVIDER credential_chain",
            f"URL_STYLE {literal(self.url_style)}",
            f"USE_SSL {str(self.use_ssl).lower()}",
        ]
        if self.endpoint:
            options.append(f"ENDPOINT {literal(self.endpoint)}")
        if self.region:
            options.append(f"REGION {literal(self.region)}")
        return (
            "LOAD httpfs;\nLOAD aws;\n"
            f"CREATE OR REPLACE TEMPORARY SECRET airflow_duckdb ({', '.join(options)});"
        )


class PodCredentials(KubernetesPodOperatorCallback):
    """Create in the resolved pod namespace, then transfer ownership to the pod."""

    def __init__(self, data: dict[str, str]):
        self.name = f"duckdb-secret-{uuid4().hex}"
        self.data = data
        self.namespace = None
        self.pod_name = None
        self.client = None

    def on_pod_manifest_created(self, *, pod_request, client, **kwargs):
        namespace = pod_request.metadata.namespace
        secret = k8s.V1Secret(
            metadata=k8s.V1ObjectMeta(name=self.name),
            type="Opaque",
            string_data=self.data,
        )
        client.create_namespaced_secret(namespace, secret)
        self.namespace = namespace
        self.pod_name = pod_request.metadata.name
        self.client = client

    def on_pod_creation(self, *, pod, client, **kwargs):
        if pod is None or pod.metadata is None or not pod.metadata.uid:
            raise RuntimeError("Cannot establish DuckDB Secret ownership without a pod UID")
        # A reattached pod can have the same fixed name. Check its actual Secret
        # references when the API returns a full pod instead of just metadata.
        if pod.spec is not None:
            uses_secret = any(
                source.secret_ref and source.secret_ref.name == self.name
                for container in pod.spec.containers
                for source in container.env_from or ()
            )
        else:
            uses_secret = pod.metadata.name == self.pod_name
        if not uses_secret or pod.metadata.namespace != self.namespace:
            self.cleanup()
            return
        owner = k8s.V1OwnerReference(
            api_version="v1", kind="Pod", name=pod.metadata.name, uid=pod.metadata.uid
        )
        client.patch_namespaced_secret(
            name=self.name,
            namespace=self.namespace,
            body=k8s.V1Secret(metadata=k8s.V1ObjectMeta(owner_references=[owner])),
        )
        self.client = None

    def cleanup(self):
        """Remove an unowned Secret if pod creation or the owner patch failed."""
        if self.client is not None:
            try:
                self.client.delete_namespaced_secret(name=self.name, namespace=self.namespace)
                self.client = None
            except Exception:
                # A cleanup error must not mask the original task failure or expose API response data.
                logging.getLogger(__name__).warning(
                    "Failed to clean up DuckDB Secret %s in %s", self.name, self.namespace
                )
