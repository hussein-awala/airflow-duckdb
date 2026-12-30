"""Render Airflow SQL templates and exercise the example queries with real DuckDB."""

from __future__ import annotations

import json
import runpy
from pathlib import Path

import duckdb
import pendulum
import pytest
from airflow_duckdb import sql

EXAMPLES = Path(__file__).parents[1] / "examples"


@pytest.fixture(scope="module")
def data_dir(tmp_path_factory):
    # Checkouts exercise the real demo inputs. Source archives omit the large
    # files, so reproduce the required columns and January count in a scratch directory.
    bundled = EXAMPLES / "data"
    if bundled.is_dir():
        return bundled
    folder = tmp_path_factory.mktemp("example_data")
    with duckdb.connect() as conn:
        conn.execute(
            """
            COPY (SELECT DATE '2025-01-01' AS FL_DATE, i * 100 AS DISTANCE, i * 20 AS AIR_TIME
                  FROM range(6) t(i)) TO ? (FORMAT PARQUET)
            """,
            [str(folder / "flights.parquet")],
        )
        conn.execute(
            """
            COPY (SELECT i AS id, CASE WHEN i < 700 THEN '01/2025' ELSE '02/2025' END AS Expires
                  FROM range(701) t(i)) TO ? (FORMAT CSV, HEADER true)
            """,
            [str(folder / "public_chauffeurs.csv")],
        )
    return folder


def render(number, tmp_path, end, data_dir):
    module = runpy.run_path(str(EXAMPLES / f"example{number}" / "duckdb.py"))
    dag = module["dag"]
    task = dag.get_task("duckdb_task")
    task.render_template_fields(
        {
            "data_interval_end": end,
            "var": {"value": {"duckdb_image": "test:local"}},
            "conn": {"duckdb_s3": {"login": "test", "password": "test"}},
        },
        jinja_env=dag.get_template_env(),
    )
    assert task.image == "test:local"
    query = task.query.replace("s3://duckdb/expired_licenses", str(tmp_path / "expired_licenses"))
    query = query.replace("s3://duckdb/", f"{data_dir}/")
    return module, sql.prepare_query(query, push=task.do_xcom_push)


@pytest.mark.parametrize("number", [1, 4])
def test_flights(number, tmp_path, monkeypatch, data_dir):
    result = tmp_path / "return.json"
    monkeypatch.setattr(sql, "XCOM_PATH", str(result))
    module, script = render(number, tmp_path, None, data_dir)
    with duckdb.connect() as conn:
        conn.execute(script)
    rows = json.loads(result.read_text())
    assert len(rows) == 5
    if number == 4:
        for i, row in enumerate(rows):
            mapped = module["FlightProcessor"](task_id=f"flight_{i}", **row)
            assert mapped.execute(context={}) > 0


@pytest.mark.parametrize(("number", "year", "expected"), [(2, 2025, 700), (3, 2099, 0)])
def test_monthly_export_and_retry(number, year, expected, tmp_path, monkeypatch, data_dir):
    result = tmp_path / "return.json"
    monkeypatch.setattr(sql, "XCOM_PATH", str(result))
    partition = tmp_path / "expired_licenses" / f"year={year}" / "month=01"
    partition.mkdir(parents=True)
    _, script = render(number, tmp_path, pendulum.datetime(year, 2, 1, tz="UTC"), data_dir)
    for _ in range(2):
        with duckdb.connect() as conn:
            conn.execute(script)
            assert json.loads(result.read_text()) == [{"expired_licenses_count": expected}]
            assert conn.execute(
                "SELECT count(*) FROM read_parquet(?)", [str(partition / "*.parquet")]
            ).fetchone() == (expected,)
