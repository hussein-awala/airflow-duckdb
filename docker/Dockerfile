FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a

ARG DUCKDB_VERSION=2.0.1

# The CLI looks up matching, packaged extensions without network access at runtime.
RUN pip install --no-cache-dir --only-binary=:all: \
        "duckdb-cli[aws,azure,httpfs,iceberg,delta]==${DUCKDB_VERSION}" \
    && mkdir -p /airflow/xcom /workspace/.duckdb \
    && packages="$(python -c 'import sysconfig; print(sysconfig.get_path("purelib"))')" \
    && test -d "$packages/.duckdb_extensions" \
    && ln -s "$packages/.duckdb_extensions" /workspace/.duckdb/extensions \
    && chown -R 10001:10001 /airflow /workspace

ENV HOME=/workspace
WORKDIR /workspace
USER 10001:10001
RUN --network=none duckdb -bail -s "LOAD httpfs; LOAD aws; LOAD azure; LOAD avro; LOAD iceberg; LOAD delta;"

ENTRYPOINT ["duckdb", "-bail"]
