# Changelog

## 0.2.0

### Upgrading from 0.1.2

This release requires Python 3.11 or newer and Apache Airflow 3.x. Stay on
`airflow-duckdb==0.1.2` for Airflow 2. Install `airflow-duckdb[kubernetes]==0.2.0`
for existing pod DAGs after upgrading Airflow. The Kubernetes provider is now
optional. For worker queries, install `airflow-duckdb[local]==0.2.0`.

The 0.1.2 pod operator uses `latest` by default. To keep the previous image
on Airflow 2, set `image="ghcr.io/hussein-awala/airflow-duckdb:0.1.0"`.

The pod operator defaults to the upstream DuckDB 2.0.1 image pinned by digest.
For bundled extensions, set `image="ghcr.io/hussein-awala/airflow-duckdb:0.2.0"`.
This image runs as UID/GID 10001. Check write permissions on mounted volumes
and test SQL against DuckDB 2 before switching production workloads.

### Changes

- Use uv for dependency locking and development, quality, integration, documentation
  and release environments. Run `uv sync --locked --python 3.13` from the checkout.
- Refresh the CLI image base to Python 3.15 and update GitHub Actions.
- Collect mapped exports in one transaction. Verify optional checksums, align
  schemas by name and retain input filenames or Hive partition columns.
- Refresh a table without dropping constraints. Configure CSV headers, delimiters
  and NULL markers.
- Wait for views and required columns, inspect schemas and fetch named batches.
- Target Apache Airflow 3.x on Python 3.11 or newer. Keep existing installations on their
  current release until the Airflow upgrade is complete.
- Install the `kubernetes` extra for pod tasks. Worker-only deployments can install just
  the `local` extra. Airflow now discovers the DuckDB connection type and `@task.duckdb`.
- Run DuckDB on the worker with native bound parameters and optional transactions.
- Add DuckDBHook, TaskFlow SQL, sensors, checks, Asset metrics and bounded database lock waits.
- Wait for a database, a file count, a table row count or a competing writer to finish.
- Filter files by age and byte size before counting them. Validate named assertions
  and optionally require Boolean results from checks.
- Return one row or a scalar from worker tasks and map TaskFlow queries over partitions.
- Configure DuckDB through the Airflow connection form. File connection tests
  now open existing databases read-only and leave missing paths untouched.
- Import Parquet, CSV and JSON into persistent tables with transactional row
  limits, optional text column types and Asset metrics.
- Bind values from upstream tasks with DuckDBQuery and `@task.duckdb`.
- Fetch Python or Arrow batches, apply parameter sets with `run_many` and group
  hook operations in a single transaction.
- Publish Parquet, CSV, JSON and JSON Lines files atomically with DuckDBExportOperator.
  Choose compression and enforce inclusive row and file size limits before publication.
- Validate worker results before transaction commit and opt into portable JSON values
  with `xcom_format="json"` to preserve exact decimals, UUIDs and binary data.
- Include example DAGs and SQL in source archives so packaged tests can run offline.
- Pin the default CLI image, bundle Delta and Iceberg, and support Azure and GCS pod credentials.
- Control pod databases, resource settings and result limits. Use workload identity or
  Kubernetes Secrets to access S3.
- Preserve quoted SQL and literal dollar signs in pod arguments. Enforce the XCom file
  budget before the sidecar reads a result.
- Exercise worker DAGs, S3 transfers, image startup and real pod lifecycle behavior in CI.
- Run the worker examples on Airflow 3.0, 3.1, 3.2, 3.3 and the latest 3.x.

## Release procedure

Use a stable `vMAJOR.MINOR.PATCH` or `MAJOR.MINOR.PATCH` tag on a reviewed main commit.
Before tagging, configure PyPI trusted publishing for `python-release.yml` and the
`pypi` environment, and allow the repository to write its GHCR package. Check that the
image and package versions are unused. A release workflow pull request rehearses a
`0.0.0` build and runs Twine checks without publishing.

On tag push, the workflow builds the wheel and source archive and runs the CI, quality
and Kubernetes suites. After they pass it tests and publishes the versioned multi-platform
image, publishes the distributions to PyPI, then attaches them to a GitHub Release with
generated notes. If a later stage fails, check what was published and rerun only failed
jobs. Never reuse a published version for different code.
