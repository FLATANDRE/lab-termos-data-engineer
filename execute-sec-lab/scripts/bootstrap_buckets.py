"""Cria os buckets do laboratório no SILO (idempotente: pode rodar quantas vezes quiser)."""
import sys
import time

from botocore.exceptions import ClientError, EndpointConnectionError

from lab import config
from lab.clients import silo_client

BUCKETS = [config.RAW_BUCKET, config.CURATED_BUCKET, config.NAIVE_BUCKET]


def main() -> int:
    client = silo_client()
    for attempt in range(30):
        try:
            client.list_buckets()
            break
        except (EndpointConnectionError, ClientError) as exc:
            print(f"aguardando SILO ({attempt + 1}/30): {exc.__class__.__name__}")
            time.sleep(2)
    else:
        print("SILO indisponível", file=sys.stderr)
        return 1
    existing = {b["Name"] for b in client.list_buckets()["Buckets"]}
    for name in BUCKETS:
        if name in existing:
            print(f"bucket já existe: {name}")
        else:
            client.create_bucket(Bucket=name)
            print(f"bucket criado: {name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
