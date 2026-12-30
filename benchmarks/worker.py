"""Measure the worker overhead against the same query on fresh DuckDB connections."""

from __future__ import annotations

import json
import platform
from statistics import median
from time import perf_counter

import duckdb
from airflow_duckdb.operators.local import DuckDBOperator
from airflow_duckdb.sql import prepare_query

QUERY = "SELECT sum(i) AS total FROM range(1000000) t(i)"
TOTAL = 499999500000


def direct():
    with duckdb.connect() as conn:
        return conn.execute(QUERY).fetchone()[0]


def benchmark():
    operator = DuckDBOperator(task_id="aggregate", query=QUERY, do_xcom_push=True)

    def worker():
        rows = operator.execute(context={})
        if not rows:
            raise RuntimeError("Missing aggregate")
        return rows[0]["total"]

    timings: dict[str, list[float]] = {"worker": [], "direct": []}
    for iteration in range(10):
        for func in (direct, worker) if iteration % 2 else (worker, direct):
            start = perf_counter()
            value = func()
            elapsed = perf_counter() - start
            if value != TOTAL:
                raise RuntimeError(f"Incorrect aggregate from {func.__name__}")
            if iteration:
                timings[func.__name__].append(elapsed)
    report = {name: median(samples) for name, samples in timings.items()}

    # Exercise long scripts separately so a scanner regression can't hide behind driver startup.
    script = "SELECT 'a;b'; /* nested /* ; */ */\n" * 10000 + QUERY
    start = perf_counter()
    result = prepare_query(script, push=True)
    report["prepare"] = perf_counter() - start
    if result.count("COPY (") != 1 or QUERY not in result:
        raise RuntimeError("Incorrect XCom export")
    print(json.dumps({"python": platform.python_version(), "duckdb": duckdb.__version__, "seconds": report}))
    # Generous bounds catch large regressions without comparing unrelated runner hardware.
    if report["worker"] > 10 * report["direct"] + 0.1 or report["prepare"] > 5:
        raise RuntimeError("Benchmark exceeded the regression budget")


if __name__ == "__main__":
    benchmark()
