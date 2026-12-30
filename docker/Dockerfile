FROM python:3.13-slim@sha256:8ecf205d1da0963036b80808e1d91b2a92c6eb305ecf9e663b5b4934e33d0f1f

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
