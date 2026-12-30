# Disposable cluster test

Use an isolated kubeconfig and a new Kind cluster. These tests create temporary namespaces, run real
DuckDB pods, read the XCom sidecar, retry a failed query, verify Secret cleanup and cancel a running pod.
Only Airflow task instance bookkeeping is mocked.

```bash
export KUBECONFIG="$(mktemp -d)/kind.yaml"
kind create cluster --name duckdb-test --kubeconfig "$KUBECONFIG" --wait 120s
docker build -t airflow-duckdb:codex-test docker
kind load docker-image airflow-duckdb:codex-test --name duckdb-test
uv run pytest -q cluster_tests
kind delete cluster --name duckdb-test
```

The pod operator defaults to a 48 KiB JSON file limit. Set `max_xcom_bytes` to a positive
byte count or `None` to opt out. Oversized results fail before the sidecar can read them.
