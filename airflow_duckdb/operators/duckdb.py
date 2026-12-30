from __future__ import annotations

from contextlib import contextmanager
from copy import copy

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret

from airflow_duckdb.operators._templates import SQLTemplateMixin
from airflow_duckdb.s3 import PodCredentials, S3FSConfig
from airflow_duckdb.sql import cli_arguments, prepare_query
from airflow_duckdb.storage import AzureBlobConfig, GCSConfig, load_extensions

DEFAULT_IMAGE = "duckdb/duckdb:2.0.1@sha256:bea79f93bb3af272364f74739bf14348d12cc7f998e743258c9bbbd0915b2f95"


class DuckDBPodOperator(SQLTemplateMixin, KubernetesPodOperator):
    """Runs a task using a KubernetesPodOperator with the DuckDB image."""

    query: str
    secrets: list
    callbacks: list

    template_fields = (
        *KubernetesPodOperator.template_fields,
        "query",
        "s3_fs_config",
        "azure",
        "gcs",
        "database",
        "memory_limit",
        "temp_directory",
    )
    template_fields_renderers = {**KubernetesPodOperator.template_fields_renderers, "query": "sql"}

    def __init__(
        self,
        query: str,
        s3_fs_config: S3FSConfig | None = None,
        image: str = DEFAULT_IMAGE,
        name: str = "duckdb",
        *,
        azure: AzureBlobConfig | None = None,
        gcs: GCSConfig | None = None,
        extensions: tuple[str, ...] = (),
        database: str | None = None,
        read_only: bool = False,
        threads: int | None = None,
        memory_limit: str | None = None,
        temp_directory: str | None = None,
        xcom_limit: int | None = None,
        max_xcom_bytes: int | None = 48 * 1024,
        **kwargs,
    ):
        self.azure = azure
        self.gcs = gcs
        self.extensions = extensions
        if image == DEFAULT_IMAGE:
            kwargs.setdefault("cmds", ["/duckdb", "-bail"])
        self.database = database
        self.read_only = read_only
        self.threads = threads
        self.memory_limit = memory_limit
        self.temp_directory = temp_directory
        self.xcom_limit = xcom_limit
        self.max_xcom_bytes = max_xcom_bytes
        self._options_active = False
        self.query = query
        self.s3_fs_config = s3_fs_config
        super().__init__(
            image=image,
            name=name,
            **kwargs,
        )

    def render_template(self, content, context, jinja_env=None, seen_oids=None):
        # Nested objects are rendered in place by Airflow. Each task needs its own
        # copy, including when a shared config is passed through partial/expand.
        if isinstance(content, (S3FSConfig, AzureBlobConfig, GCSConfig)):
            content = copy(content)
        return super().render_template(content, context, jinja_env, seen_oids)

    @contextmanager
    def _pod_options(self):
        """Apply attempt-specific options without modifying caller-owned lists."""
        if self._options_active:
            yield
            return
        query = prepare_query(
            self.query, push=self.do_xcom_push, xcom_limit=self.xcom_limit, max_xcom_bytes=self.max_xcom_bytes
        )
        config = self.s3_fs_config
        credentials = None
        secret_name = None
        if config:
            data = config.credentials()
            query = f"{config.setup_sql()}\n{query}"
            credentials = PodCredentials(data) if data else None
            secret_name = credentials.name if credentials else config.secret_name

        names = [secret_name] if secret_name else []
        for storage in (self.azure, self.gcs):
            if storage:
                query = f"{storage.setup_sql()}\n{query}"
                if storage.secret_name:
                    names.append(storage.secret_name)

        self.arguments = cli_arguments(
            load_extensions(self.extensions) + query,
            database=self.database,
            read_only=self.read_only,
            threads=self.threads,
            memory_limit=self.memory_limit,
            temp_directory=self.temp_directory,
        )
        secrets, callbacks = self.secrets, self.callbacks
        self._options_active = True
        try:
            if names:
                self.secrets = [*secrets, *(Secret("env", None, secret=n) for n in dict.fromkeys(names))]
            if credentials:
                self.callbacks = [credentials, *callbacks]
            yield
        finally:
            self._options_active = False
            self.secrets, self.callbacks = secrets, callbacks
            if credentials:
                credentials.cleanup()

    def execute(self, context):
        # Rebuild any cached manifest so the new attempt references its own Secret.
        # The provider decides whether an existing remote pod can be reattached.
        self.pod_request_obj = self.pod = self.remote_pod = None
        with self._pod_options():
            return super().execute(context)

    def build_pod_request_obj(self, context=None, *, dry_run=False):
        """Use the same SQL and credential references for previews and real launches."""
        arguments = self.arguments
        try:
            with self._pod_options():
                return super().build_pod_request_obj(context=context, dry_run=dry_run)
        finally:
            self.arguments = arguments
