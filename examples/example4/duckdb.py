"""
This is an example of how to use the DuckDBPodOperator to extract data from a parquet table
and use the result to create new tasks dynamically.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

from airflow.sdk import DAG, BaseOperator
from airflow_duckdb.operators.duckdb import DuckDBPodOperator, S3FSConfig

if TYPE_CHECKING:
    from airflow.sdk import Context


class FlightProcessor(BaseOperator):
    def __init__(
        self,
        flight_date: str,
        distance: float,
        air_minutes: int,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.flight_date = flight_date
        self.distance = distance
        self.air_minutes = air_minutes

    def execute(self, context: Context) -> float:
        self.log.info("Processing flight on %s with distance %s", self.flight_date, self.distance)
        return self.distance * 60 / self.air_minutes


with DAG(
    "duckdb_example4",
    start_date=datetime(2024, 2, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
) as dag:
    duckdb_flights = DuckDBPodOperator(
        task_id="duckdb_task",
        image="{{ var.value.duckdb_image }}",
        query="flights.sql",
        do_xcom_push=True,
        s3_fs_config=S3FSConfig(
            endpoint="minio.default.svc.cluster.local:443",
            access_key_id="{{ conn.duckdb_s3.login }}",
            secret_access_key="{{ conn.duckdb_s3.password }}",
        ),
    )
    FlightProcessor.partial(
        task_id="process_flights",
    ).expand_kwargs(
        duckdb_flights.output,
    )
