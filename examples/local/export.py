"""Export a result larger than the default XCom row budget and verify it in a second task."""

from __future__ import annotations

from airflow.sdk import DAG, Asset
from airflow_duckdb.operators.check import DuckDBCheckOperator
from airflow_duckdb.operators.export import DuckDBExportOperator

with DAG("duckdb_export", schedule=None, catchup=False, params={"output_dir": "/tmp"}):
    publish = DuckDBExportOperator(
        task_id="publish",
        query="SELECT i FROM range($size) t(i)",
        parameters={"size": 10000},
        destination="{{ params.output_dir }}/duckdb-{{ ti.id }}.parquet",
        min_rows=10000,
        max_rows=10000,
        parquet_compression="zstd",
        overwrite=True,
        outlets=[Asset("duckdb://demo/export")],
    )

    DuckDBCheckOperator(
        task_id="verify",
        query="SELECT count(*) = $file.rows AND sum(i) = 49995000 FROM read_parquet($file.path)",
        parameters={"file": publish.output},
    )
