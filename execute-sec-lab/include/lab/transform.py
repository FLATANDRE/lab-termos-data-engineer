"""Transformação diária com DuckDB.

Duas propriedades importantes para a idempotência:
1. A saída é função PURA da entrada (dia + versão da transformação): sem now(), sem uuid.
2. As linhas são ordenadas (ORDER BY ALL), então o arquivo e o checksum lógico são estáveis.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass

import duckdb

BASE_COLS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
    "trip_distance", "RatecodeID", "PULocationID", "DOLocationID", "payment_type",
    "fare_amount", "tip_amount", "tolls_amount", "total_amount",
]

VERSIONS = ("v1", "v2")

# v1: colunas base + trip_minutes
# v2: v1 + tip_pct + avg_speed_mph (a "mudança de regra" que motiva o backfill)
_V1_EXTRA = "ROUND(date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0, 2) AS trip_minutes"
_V2_EXTRA = (
    ", ROUND(100.0 * tip_amount / NULLIF(fare_amount, 0), 2) AS tip_pct"
    ", ROUND(trip_distance / NULLIF(date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 3600.0, 0), 2) AS avg_speed_mph"
)

_REJECT_CASE = """
CASE
  WHEN tpep_dropoff_datetime < tpep_pickup_datetime THEN 'dropoff_antes_do_pickup'
  WHEN fare_amount < 0 THEN 'tarifa_negativa'
  WHEN trip_distance < 0 THEN 'distancia_negativa'
  WHEN total_amount < 0 THEN 'total_negativo'
  ELSE NULL
END
"""


@dataclass
class DayResult:
    rows_in_day: int
    rows_valid: int
    rows_rejected: int
    rejected_by_reason: dict
    columns: list
    logical_checksum: str
    file_sha256: str


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def process_day(src_parquet: str, day: str, version: str, out_parquet: str,
                add_ingested_at: bool = False) -> DayResult:
    """Lê o arquivo mensal, filtra o dia (pelo pickup), valida e grava o Parquet da partição.

    add_ingested_at=True existe só para o pipeline INGÊNUO (coluna não determinística).
    """
    if version not in VERSIONS:
        raise ValueError(f"transform_version inválida: {version!r}; use {VERSIONS}")
    con = duckdb.connect()
    con.execute("SET threads TO 1")  # saída byte a byte estável
    cols = ", ".join(f'"{c}"' for c in BASE_COLS)
    con.execute(
        f"""CREATE TEMP TABLE classified AS
            SELECT {cols}, {_REJECT_CASE} AS reject_reason
            FROM read_parquet(?)
            WHERE CAST(tpep_pickup_datetime AS DATE) = CAST(? AS DATE)""",
        [src_parquet, day],
    )
    total = con.execute("SELECT count(*) FROM classified").fetchone()[0]
    rejected = dict(
        con.execute(
            "SELECT reject_reason, count(*) FROM classified WHERE reject_reason IS NOT NULL GROUP BY 1 ORDER BY 1"
        ).fetchall()
    )
    extra = _V1_EXTRA + (_V2_EXTRA if version == "v2" else "")
    if add_ingested_at:
        extra += ", now() AS ingested_at"
    con.execute(
        f"""COPY (
              SELECT {cols}, {extra} FROM classified WHERE reject_reason IS NULL ORDER BY ALL
            ) TO '{out_parquet}' (FORMAT PARQUET, COMPRESSION ZSTD)"""
    )
    rows_valid, checksum = con.execute(
        "SELECT count(*), coalesce(bit_xor(hash(t)), 0)::VARCHAR FROM (SELECT * FROM read_parquet(?)) t",
        [out_parquet],
    ).fetchone()
    columns = [r[0] for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [out_parquet]).fetchall()]
    con.close()
    return DayResult(
        rows_in_day=total, rows_valid=rows_valid, rows_rejected=total - rows_valid,
        rejected_by_reason=rejected, columns=columns,
        logical_checksum=checksum, file_sha256=sha256_file(out_parquet),
    )
