# From a file to a checked result

## Wait for a file

Use the environment from [Start here](index.md). This standalone example
executes the same hook and sensor methods used by tasks. It writes one CSV,
loads it into a temporary DuckDB file and checks the total in a new connection.
Save the block as `demo.py` and run `.venv/bin/python demo.py`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from airflow_duckdb.hooks.duckdb import DuckDBHook
from airflow_duckdb.operators.check import DuckDBCheckOperator
from airflow_duckdb.sensors.duckdb import DuckDBSensor

with TemporaryDirectory() as folder:
    source = Path(folder) / "orders.csv"
    ready = DuckDBSensor(task_id="ready", file_pattern=str(source))
    assert not ready.poke({})
    source.write_text("amount\n13\n32\n")
    assert ready.poke({})

    db = str(Path(folder) / "orders.duckdb")
    hook = DuckDBHook(database=db, lock_timeout=3)
    hook.run("CREATE TABLE orders AS FROM read_csv(?)", [str(source)])
    assert hook.table_exists("orders")
    assert hook.get_scalar("SELECT sum(amount) FROM orders") == 45
    check = DuckDBCheckOperator(
        task_id="check_total",
        database=db,
        query="SELECT count(*) = 2, sum(amount) = $expected FROM orders",
        parameters={"expected": 45},
        do_xcom_push=True,
    )
    assert check.execute(context={}) is True
```

Airflow may log a warning about execution outside the task runner for this
standalone demo. In a DAG, declare tasks and set dependencies with `ready >> load >> check`.
Let Airflow call the task methods. Choose a table with `table="orders", schema="main"`
or a condition with `query="SELECT count(*) >= 2 FROM orders"` instead of a file pattern.
Set `mode="reschedule"`, a poke interval and a timeout to free worker slots while waiting.

## Bind TaskFlow values

A `@task.duckdb` function can return SQL text, a SQL file name or a `DuckDBQuery`
containing either along with positional or named parameters. Use the latter to
bind values produced by the function, including results of upstream tasks.

```python
from airflow.sdk import DAG, task
from airflow_duckdb.decorators.duckdb import DuckDBQuery

with DAG("bound_values", schedule=None, catchup=False):

    @task
    def customer():
        return "O'Brien"

    @task.duckdb()
    def report(name):
        return DuckDBQuery("SELECT $name AS customer", {"name": name})

    report(customer())
```

Airflow renders the SQL template. The returned parameter values go directly to
DuckDB without another Jinja pass. Supply parameters in one place, either on
the decorator or in the returned query. The downstream task receives result
rows. Use trusted SQL and bind values on the final statement.

## Publish an Asset

The [quick start](index.md#run-your-first-dag) installs the worker extra
from the lock. For a deployment, install the provider on both the DAG processor
and workers. Restart long-running processes so Airflow discovers the DuckDB
connection type and decorator.

In [the quality DAG](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/quality.py),
the function decorated with `@task.duckdb(profile=True, xcom_format="json")`
returns SQL and a bound input size at execution time. The [JSON format](operations.md#choose-a-worker-result-format)
keeps the decimal amount exact and encodes the binary payload as Base64.
Import `task` from `airflow.sdk`, or import `duckdb_task` directly from
`airflow_duckdb.decorators.duckdb` and use `@duckdb_task(profile=True, xcom_format="json")`.
DuckDB runs the query and returns rows as dictionaries.
The check receives the rows via a bound parameter. This DAG requires one
row with three named Boolean values, all TRUE. NULL, missing rows, extra rows
and incorrect column names fail the check. Put the Asset
in the check's `outlets` so consumers see only validated results.

Set `profile=True` to capture available timings, rows scanned, memory and I/O metrics
for the final query. The operator adds these numeric measurements to the event's
`extra["duckdb"]`. DuckDB may omit metrics for some statement types.
Use [file exports](export.md) to pass only a path, row count and byte size.
See [result limits](operations.md#result-limits).

## Wait for a producer

A table or view sensor opens a persistent DuckDB file read-only by default and waits if
the database has not arrived yet. The same wait behavior applies to an explicit
`read_only=True` query sensor. Database corruption and SQL errors fail the task.
Each poke closes its connection. Use a shared filesystem visible to all workers.

For partitioned input, set `file_pattern="/data/2026-01-01/part-*.parquet"` and
`min_files=8` to wait for eight or more matching paths. The default is one.
Publish completed files by renaming them into place so partial files do not count.

For a table created before loading finishes, use a minimum row count. The check
counts up to that many rows, including rows with NULL values.

```python
from airflow_duckdb.sensors.duckdb import DuckDBSensor

ready = DuckDBSensor(
    task_id="wait_for_orders",
    duckdb_conn_id="warehouse",
    table="orders",
    required_columns=["order_id", "amount"],
    min_rows=100,
    wait_on_lock=True,
    mode="reschedule",
    poke_interval=60,
    timeout=1800,
)
```

By default a conflicting database lock fails the poke after any configured
`lock_timeout`. With `wait_on_lock=True`, a conflicting lock at connection time
causes another poke until the sensor times out. Other I/O errors still fail.
Prefer a short lock timeout in reschedule mode to release the worker promptly.

## Require Boolean checks

With the default truthiness rule a nonempty string such as `'false'` passes.
Use `strict_boolean=True` to accept only SQL Boolean true values. To detect a
missing, renamed or reordered assertion, declare the exact column names in
order. Failures then identify the failed checks by name. Without
`expected_columns` the error uses one-based positions.

```python
from airflow_duckdb.operators.check import DuckDBCheckOperator

verify = DuckDBCheckOperator(
    task_id="verify",
    duckdb_conn_id="warehouse",
    query="""
        SELECT count(*) > 0 AS has_rows,
               count(*) = count(order_id) AS has_ids,
               count(*) = count(DISTINCT order_id) AS unique_ids
        FROM orders
    """,
    strict_boolean=True,
    expected_columns=["has_rows", "has_ids", "unique_ids"],
)
```

With `transactional=True`, a failed assertion rolls back database changes made
by earlier statements in the same task.

## Wait for complete input files

To ignore empty files and recent writes, apply both filters to each path before
counting matches. This sensor waits for four Parquet files of at least 1 KiB
each, last modified at least two minutes ago.

```python
from airflow_duckdb.sensors.duckdb import DuckDBSensor

parts = DuckDBSensor(
    task_id="wait_for_parts",
    file_pattern="/data/parts/*.parquet",
    min_files=4,
    min_file_bytes=1024,
    min_file_age_seconds=120,
    mode="reschedule",
    poke_interval=60,
    timeout=1800,
)
```

Both filters default to zero, so an empty marker can still signal readiness.
Active filters use DuckDB file metadata. A missing required timestamp cannot
satisfy an age check. An idle writer can resume later, so use atomic publication
or a completion marker when the producer supports it.

## Wait for a view or schema change

Use `view="daily_sales"` instead of `table="daily_sales"` to wait for a view.
Both targets support `schema`, `required_columns=["order_id", "amount"]` and
`min_rows`. Column names must match the declared spelling, including case.
Extra columns and reordered columns are fine. Each poke checks the object
kind and names before looking for rows. Counting a view can execute its query.

For a SQL sensor, use `strict_boolean=True` to wait for SQL TRUE in the
first cell. A non-empty string like `'false'`, the number 1, NULL or an empty
result keeps the sensor waiting. The default uses Python truthiness.

All sensor modes accept templated DuckDB settings such as
`config={"threads": 2}`. Task settings override connection defaults.
