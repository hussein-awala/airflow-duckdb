# Airflow DuckDB

Run a SQL task in an Airflow 3 worker, or launch a Kubernetes pod with its own
DuckDB CLI. Start with a worker to try the examples on a laptop.

| What you need | Start with |
| --- | --- |
| Bind Python values to a query | [DuckDBOperator](worker.md) |
| Export large results without passing rows through XCom | [File exports](export.md) |
| Load Parquet, CSV or JSON into a persistent table | [File imports](export.md#load-files-into-a-table) |
| Process partitions in parallel and combine summaries | [Dynamic mapping](mapping.md) |
| Write SQL in a Python function | [TaskFlow](worker.md#publish-an-asset) |
| Check data or wait for a file | [Checks and sensors](worker.md#wait-for-a-file) |
| Query Delta and Iceberg snapshots | [Lakehouse tutorial](storage.md) |
| Isolate compute in Kubernetes | [DuckDBPodOperator](storage.md#launch-a-pod) |
| Share a file or connect to MotherDuck | [Connection guide](operations.md) |

## Run your first DAG

Use a fresh checkout, Python 3.13 and [uv](https://docs.astral.sh/uv/).
Run these commands at the repository root in a new shell. The temporary directory
keeps example metadata separate from your regular Airflow installation.

```bash
export AIRFLOW_HOME="$(mktemp -d)"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/examples/local"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED=False
uv sync --python 3.13 --no-dev --extra local
.venv/bin/airflow db migrate
.venv/bin/airflow dags test duckdb_worker
.venv/bin/airflow dags test duckdb_quality
```

On Airflow 3.0, run `.venv/bin/airflow dags reserialize` after migration in this
isolated environment to register the Asset before testing the quality DAG.

The first DAG returns the run ID and the sum of the numbers 0 through 9.
The second publishes an Asset when that sum is 45. Continue with the
[worker tutorial](worker.md) to build a file-backed workflow.
