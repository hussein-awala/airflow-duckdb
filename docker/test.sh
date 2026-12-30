#!/usr/bin/env bash
set -euo pipefail

image=${1:-airflow-duckdb:test}
# Stand-ins only. The extension must resolve these without contacting AWS.
result=$(docker run --rm --network none \
    -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e AWS_REGION=us-east-1 \
    "$image" -json -s "
        LOAD httpfs; LOAD aws; LOAD azure; LOAD avro; LOAD iceberg; LOAD delta;
        CREATE TEMPORARY SECRET smoke (TYPE s3, PROVIDER credential_chain);
        COPY (SELECT 42 AS answer) TO '/airflow/xcom/return.json' (FORMAT JSON, ARRAY true);
        SELECT * FROM read_json_auto('/airflow/xcom/return.json');
    ")
grep -Fq '"answer":42' <<<"$result"
if docker run --rm --network none "$image" -s 'SELECT * FROM missing_table; SELECT 1;'; then
    echo "DuckDB did not report a SQL failure" >&2
    exit 1
fi
