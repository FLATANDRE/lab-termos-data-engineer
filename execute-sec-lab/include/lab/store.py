"""Camada de armazenamento.

Três implementações com a mesma interface:
- S3Store: fala com o SILO (ou qualquer storage S3) via boto3.
- MemoryStore: usada nos testes unitários.
- DryRunStore: LEITURAS passam, ESCRITAS são apenas registradas. É o coração do dry run:
  o código do pipeline é o mesmo, só muda a camada de escrita.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

try:  # botocore só é necessário para S3Store
    from botocore.exceptions import ClientError
except Exception:  # pragma: no cover
    ClientError = Exception  # type: ignore


@dataclass
class IntendedWrite:
    op: str
    bucket: str
    key: str
    size_bytes: int

    def as_dict(self) -> dict:
        return {"op": self.op, "destino": f"s3://{self.bucket}/{self.key}", "bytes": self.size_bytes}


class S3Store:
    def __init__(self, client):
        self.client = client

    def exists(self, bucket: str, key: str) -> bool:
        try:
            self.client.head_object(Bucket=bucket, Key=key)
            return True
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"404", "NoSuchKey", "NotFound"}:
                return False
            raise

    def size(self, bucket: str, key: str) -> int:
        return int(self.client.head_object(Bucket=bucket, Key=key)["ContentLength"])

    def download(self, bucket: str, key: str, path: str) -> None:
        self.client.download_file(bucket, key, path)

    def upload(self, path: str, bucket: str, key: str) -> None:
        self.client.upload_file(path, bucket, key)

    def get_bytes(self, bucket: str, key: str) -> bytes | None:
        try:
            return self.client.get_object(Bucket=bucket, Key=key)["Body"].read()
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"404", "NoSuchKey", "NotFound"}:
                return None
            raise

    def put_bytes(self, data: bytes, bucket: str, key: str) -> None:
        self.client.put_object(Bucket=bucket, Key=key, Body=data)

    def list_keys(self, bucket: str, prefix: str = "") -> list[str]:
        keys: list[str] = []
        token = None
        while True:
            kwargs = {"Bucket": bucket, "Prefix": prefix}
            if token:
                kwargs["ContinuationToken"] = token
            resp = self.client.list_objects_v2(**kwargs)
            keys += [o["Key"] for o in resp.get("Contents", [])]
            if not resp.get("IsTruncated"):
                return sorted(keys)
            token = resp["NextContinuationToken"]


class MemoryStore:
    def __init__(self):
        self.objects: dict[tuple[str, str], bytes] = {}

    def exists(self, bucket, key):
        return (bucket, key) in self.objects

    def size(self, bucket, key):
        return len(self.objects[(bucket, key)])

    def download(self, bucket, key, path):
        with open(path, "wb") as fh:
            fh.write(self.objects[(bucket, key)])

    def upload(self, path, bucket, key):
        with open(path, "rb") as fh:
            self.objects[(bucket, key)] = fh.read()

    def get_bytes(self, bucket, key):
        return self.objects.get((bucket, key))

    def put_bytes(self, data, bucket, key):
        self.objects[(bucket, key)] = data

    def list_keys(self, bucket, prefix=""):
        return sorted(k for (b, k) in self.objects if b == bucket and k.startswith(prefix))


@dataclass
class DryRunStore:
    """Envolve outro Store: lê de verdade, mas NUNCA escreve."""

    inner: object
    intended: list[IntendedWrite] = field(default_factory=list)
    dry_run: bool = True

    # leituras: delegam
    def exists(self, bucket, key):
        return self.inner.exists(bucket, key)

    def size(self, bucket, key):
        return self.inner.size(bucket, key)

    def download(self, bucket, key, path):
        return self.inner.download(bucket, key, path)

    def get_bytes(self, bucket, key):
        return self.inner.get_bytes(bucket, key)

    def list_keys(self, bucket, prefix=""):
        return self.inner.list_keys(bucket, prefix)

    # escritas: só registram a intenção
    def upload(self, path, bucket, key):
        self.intended.append(IntendedWrite("upload", bucket, key, os.path.getsize(path)))

    def put_bytes(self, data, bucket, key):
        self.intended.append(IntendedWrite("put", bucket, key, len(data)))
