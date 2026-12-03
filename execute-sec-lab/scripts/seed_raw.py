"""Baixa meses da NYC TLC (Yellow Taxi, Parquet) para o bucket raw do SILO.

Uso: python seed_raw.py 2025-01 [2025-02 ...]
"""
import sys

from lab.clients import silo_client
from lab.ingest import ensure_raw
from lab.store import S3Store


def main(months: list[str]) -> int:
    store = S3Store(silo_client())
    for month in months or ["2025-01"]:
        print(ensure_raw(store, month))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
