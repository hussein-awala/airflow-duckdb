# Map a DuckDB query over partitions

Use dynamic task mapping when an upstream task discovers the partitions at run
time. The [example DAG](https://github.com/hussein-awala/airflow-duckdb/blob/main/examples/local/mapped.py)
splits 300 integers into three ranges. Each task has its own in-memory DuckDB
connection and can run on a different worker.

## Run locally

Use the environment from [Start here](index.md). Run the DAG from the checkout.

```bash
.venv/bin/airflow dags test duckdb_mapped
```

Look for three successful `summarize` task instances. Each returns a single
dictionary using [row mode](operations.md#choose-a-result-shape).

| Input range | Rows | Subtotal |
| --- | ---: | ---: |
| 0 through 99 | 100 | 4,950 |
| 100 through 199 | 100 | 14,950 |
| 200 through 299 | 100 | 24,950 |
| **Combined** | **300** | **44,850** |

## How the tasks connect

1. `partitions()` returns a list of dictionaries. Each dictionary supplies the
   lower and upper bounds for one query.
2. `summarize.expand_kwargs(partitions())` creates one mapped instance per
   dictionary. Each function returns a [bound query](worker.md#bind-taskflow-values).
3. `combine(summaries)` iterates the mapped outputs and binds their summary
   rows as a single parameter. DuckDB uses `unnest` to aggregate the rows.
4. `verify` checks the partition count, row count and total. A missing or
   duplicated partition fails the example.

## Scale the pattern

Return only small summaries through XCom. The example collects all summaries
in the reducing task. For many large partitions, [export files](export.md) to
unique paths on shared storage and query those files in the reducing task.
Avoid concurrent writers to the same DuckDB database file. Limit concurrency
with an Airflow pool when each mapped task uses several DuckDB threads.
