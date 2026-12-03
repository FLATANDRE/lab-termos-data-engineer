"""Cliente S3 para o SILO a partir de variáveis de ambiente (usado pelos scripts e pelos testes).

Dentro do Airflow, as tasks usam a Connection `silo_s3` (S3Hook); aqui o mesmo endpoint vem do ambiente.
"""
from __future__ import annotations

import os

import boto3
from botocore.config import Config


def silo_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("SILO_ENDPOINT_URL", "http://localhost:9000"),
        aws_access_key_id=os.environ.get("SILO_ROOT_USER", "silo-admin"),
        aws_secret_access_key=os.environ.get("SILO_ROOT_PASSWORD", "silo-secret-123"),
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
    )
