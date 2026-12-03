"""Constantes do laboratório (buckets, prefixos e fonte de dados)."""
from __future__ import annotations

# Buckets criados no SILO por scripts/bootstrap_buckets.py
RAW_BUCKET = "raw"          # dados brutos, exatamente como baixados da fonte
CURATED_BUCKET = "curated"  # pipeline idempotente (resultado correto)
NAIVE_BUCKET = "naive"      # pipeline ingênuo (mostra duplicação)

# Fonte: NYC TLC Trip Record Data (Yellow Taxi), arquivos Parquet mensais, acesso público.
# Página oficial: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
# Também disponível no Kaggle (busque por "NYC Yellow Taxi Trip Data").
TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"

AIRFLOW_CONN_ID = "silo_s3"


def raw_key(month: str) -> str:
    """Chave do arquivo mensal bruto. month = 'YYYY-MM'."""
    return f"yellow/{month}/yellow_tripdata_{month}.parquet"


def partition_prefix(day: str) -> str:
    """Prefixo da partição diária. day = 'YYYY-MM-DD'."""
    return f"trips/dt={day}/"


def data_key(day: str) -> str:
    """Chave DETERMINÍSTICA do dado da partição (sem uuid, sem timestamp)."""
    return f"{partition_prefix(day)}part-0000.parquet"


def manifest_key(day: str) -> str:
    """Manifesto da partição: é o marcador de 'commit' (equivalente ao _SUCCESS)."""
    return f"{partition_prefix(day)}_manifest.json"
