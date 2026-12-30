"""Export a result larger than the default XCom row budget and load it into a DuckDB table."""

from __future__ import annotations

from airflow.sdk import DAG, Asset
from airflow_duckdb.operators.check import DuckDBCheckOperator
from airflow_duckdb.operators.export import DuckDBExportOperator
from airflow_duckdb.operators.import_file import DuckDBImportOperator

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
        checksum=True,
        outlets=[Asset("duckdb://demo/export")],
    )

    warehouse = "{{ ti.xcom_pull(task_ids='publish')['path'] }}.duckdb"
    load = DuckDBImportOperator(
        task_id="load",
        source=publish.output,
        database=warehouse,
        table="items",
        mode="replace",
        min_rows=10000,
        outlets=[Asset("duckdb://demo/items")],
    )

    verify = DuckDBCheckOperator(
        task_id="verify",
        database=warehouse,
        read_only=True,
        query="SELECT count(*) = $file.rows AND sum(i) = 49995000 FROM items",
        parameters={"file": publish.output},
    )
    load >> verify
