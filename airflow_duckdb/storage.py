"""Pod storage configuration. Credential values stay in the pod environment."""

from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar

from airflow_duckdb.sql import literal


@dataclass(kw_only=True)
class AzureBlobConfig:
    """Authenticate with Azure workload identity or a dedicated Azure SDK environment Secret."""

    template_fields: ClassVar = ("account_name", "secret_name")
    account_name: str
    secret_name: str | None = None

    def setup_sql(self) -> str:
        if not self.account_name.strip() or (self.secret_name is not None and not self.secret_name.strip()):
            raise ValueError("Provide a non-empty Azure account name and omit unused secret_name")
        return (
            "LOAD azure;\nCREATE OR REPLACE TEMPORARY SECRET airflow_azure "
            f"(TYPE azure, PROVIDER credential_chain, ACCOUNT_NAME {literal(self.account_name)});"
        )


@dataclass(kw_only=True)
class GCSConfig:
    """Use a dedicated Kubernetes Secret containing the two GCS HMAC environment variables."""

    template_fields: ClassVar = ("secret_name",)
    secret_name: str

    def setup_sql(self) -> str:
        if not self.secret_name or not self.secret_name.strip():
            raise ValueError("Provide a non-empty GCS secret_name")
        return (
            "LOAD httpfs;\n"
            "SELECT CASE WHEN coalesce(getenv('GCS_KEY_ID'), '') = '' OR "
            "coalesce(getenv('GCS_SECRET'), '') = '' THEN error('Missing GCS HMAC credentials') END;\n"
            "CREATE OR REPLACE TEMPORARY SECRET airflow_gcs "
            "(TYPE gcs, KEY_ID getenv('GCS_KEY_ID'), SECRET getenv('GCS_SECRET'));"
        )


def load_extensions(extensions: tuple[str, ...]) -> str:
    """Load explicitly requested lakehouse extensions and their prerequisites."""
    commands = {"iceberg": "LOAD avro; LOAD iceberg;", "delta": "LOAD delta;"}
    if any(name not in commands for name in extensions):
        raise ValueError("Choose extensions from iceberg and delta")
    return "".join(commands[name] + "\n" for name in dict.fromkeys(extensions))
