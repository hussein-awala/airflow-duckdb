FROM python:3.13-slim

ARG DUCKDB_VERSION=2.0.1

# The CLI looks up matching, packaged extensions without network access at runtime.
RUN pip install --no-cache-dir --only-binary=:all: \
        "duckdb-cli[aws,azure,httpfs,iceberg]==${DUCKDB_VERSION}" \
    && mkdir -p /airflow/xcom /workspace/.duckdb \
    && ln -s /usr/local/lib/python3.13/site-packages/.duckdb_extensions /workspace/.duckdb/extensions \
    && chown -R 10001:10001 /airflow /workspace

ENV HOME=/workspace
WORKDIR /workspace
USER 10001:10001
RUN duckdb -bail -s "LOAD httpfs; LOAD aws; LOAD azure; LOAD avro; LOAD iceberg;"

ENTRYPOINT ["duckdb", "-bail"]
