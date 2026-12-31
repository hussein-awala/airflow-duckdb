# Disposable cluster test

Run from the repository root with Docker, Kind and uv installed. The locked
development group includes the Airflow Kubernetes provider. Use an isolated
kubeconfig and a new Kind cluster. These tests create temporary namespaces, run real
DuckDB pods, read the XCom sidecar, retry a failed query, verify Secret cleanup and cancel a running pod.
Only Airflow task instance bookkeeping is mocked.

```bash
(
  set -e
  export KUBECONFIG="$(mktemp -d)/kind.yaml"
  cluster="duckdb-test-$$"
  kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --wait 120s
  trap 'kind delete cluster --name "$cluster"' EXIT
  docker build -t airflow-duckdb:codex-test docker
  kind load docker-image airflow-duckdb:codex-test --name "$cluster"
  uv run --locked --python 3.13 pytest -q cluster_tests
)
```

The pod operator defaults to a 48 KiB JSON file limit. Set `max_xcom_bytes` to a positive
byte count or `None` to opt out. Oversized results fail before the sidecar can read them.
