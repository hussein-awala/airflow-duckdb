"""Publish partitions in parallel and reduce their metadata into one transactional load."""

from __future__ import annotations

from airflow.sdk import DAG
from airflow_duckdb.operators.check import DuckDBCheckOperator
from airflow_duckdb.operators.export import DuckDBExportOperator
from airflow_duckdb.operators.import_file import DuckDBImportOperator

with DAG("duckdb_combine_files", schedule=None, catchup=False, params={"output_dir": "/tmp"}):
    parts = DuckDBExportOperator.partial(
        task_id="publish",
        query="SELECT i AS id FROM range($lo, $hi) t(i)",
        destination="{{ params.output_dir }}/part-{{ ti.id }}.parquet",
        checksum=True,
        overwrite=True,
    ).expand(parameters=[{"lo": 0, "hi": 10}, {"lo": 10, "hi": 20}])

    database = "{{ params.output_dir }}/orders-{{ run_id | replace('/', '_') }}.duckdb"
    load = DuckDBImportOperator(
        task_id="load",
        source=parts.output,
        database=database,
        table="orders",
        filename_column="source_file",
        mode="replace",
        min_rows=20,
        max_rows=20,
    )
    load >> DuckDBCheckOperator(
        task_id="verify",
        database=database,
        read_only=True,
        query="SELECT count(DISTINCT source_file) = 2, count(DISTINCT id) = 20, sum(id) = 190 FROM orders",
    )
