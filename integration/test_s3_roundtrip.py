"""Exercise the actual CLI and AWS extensions against a loopback S3 endpoint."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import boto3
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow_duckdb import sql
from airflow_duckdb.operators.duckdb import DuckDBPodOperator, S3FSConfig
from moto.server import ThreadedMotoServer


def test_s3_round_trip(tmp_path, monkeypatch):
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        _, port = server.get_host_and_port()
        config = S3FSConfig(
            endpoint=f"127.0.0.1:{port}",
            use_ssl=False,
            region="us-east-1",
            access_key_id="testing",
            secret_access_key="test-key",
            session_token="test-token",
        )
        s3 = boto3.client(
            "s3",
            endpoint_url=f"http://{config.endpoint}",
            region_name=config.region,
            aws_access_key_id=config.access_key_id,
            aws_secret_access_key=config.secret_access_key,
            aws_session_token=config.session_token,
        )
        s3.create_bucket(Bucket="duckdb-demo")
        s3.put_object(Bucket="duckdb-demo", Key="input.csv", Body=b"n\n1\n41\n")

        monkeypatch.setattr(sql, "XCOM_PATH", "return.json")
        task = DuckDBPodOperator(
            task_id="round_trip",
            s3_fs_config=config,
            do_xcom_push=True,
            query="""
                CREATE TEMP TABLE items AS FROM read_csv('s3://duckdb-demo/input.csv');
                COPY items TO 's3://duckdb-demo/export.parquet' (FORMAT PARQUET);
                SELECT sum(n) AS total FROM read_parquet('s3://duckdb-demo/export.parquet');
            """,
        )
        # Replace only the cluster launch. Use the same CLI arguments and AWS
        # environment that the task would give the pod, with no inherited AWS profile.
        with patch.object(KubernetesPodOperator, "execute"):
            task.execute(context={})
        cli = Path(sys.executable).with_name("duckdb")
        subprocess.run(
            [cli, "-bail", *task.arguments],
            check=True,
            timeout=45,
            cwd=tmp_path,
            env={
                "HOME": str(tmp_path),
                "AWS_EC2_METADATA_DISABLED": "true",
                "AWS_REGION": config.region,
                **config.credentials(),
            },
        )
        assert json.loads((tmp_path / "return.json").read_text()) == [{"total": 42}]
        parquet = s3.get_object(Bucket="duckdb-demo", Key="export.parquet")["Body"].read()
        assert parquet.startswith(b"PAR1") and parquet.endswith(b"PAR1")
    finally:
        server.stop()
