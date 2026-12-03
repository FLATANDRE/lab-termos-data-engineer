import os
import sys

import duckdb
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "include"))

from lab import config  # noqa: E402
from lab.store import MemoryStore  # noqa: E402


@pytest.fixture()
def raw_store(tmp_path):
    """Store em memória com um 'mês bruto' sintético (3 dias + sujeira proposital)."""
    src = tmp_path / "raw.parquet"
    duckdb.execute(
        f"""COPY (
          SELECT * FROM (VALUES
            (1, TIMESTAMP '2025-01-01 10:00:00', TIMESTAMP '2025-01-01 10:20:00', 1, 3.2, 1, 100, 200, 1, 15.0, 3.0, 0.0, 20.0),
            (2, TIMESTAMP '2025-01-01 11:00:00', TIMESTAMP '2025-01-01 11:10:00', 2, 1.1, 1, 101, 201, 2, 8.0, 0.0, 0.0, 10.0),
            (1, TIMESTAMP '2025-01-01 12:00:00', TIMESTAMP '2025-01-01 11:00:00', 1, 2.0, 1, 100, 200, 1, 9.0, 1.0, 0.0, 11.0),
            (2, TIMESTAMP '2025-01-01 13:00:00', TIMESTAMP '2025-01-01 13:30:00', 1, 5.0, 1, 102, 202, 1, -7.0, 0.0, 0.0, 7.0),
            (1, TIMESTAMP '2025-01-02 09:00:00', TIMESTAMP '2025-01-02 09:15:00', 1, 2.5, 1, 103, 203, 1, 12.0, 2.0, 0.0, 15.0),
            (2, TIMESTAMP '2025-01-03 09:00:00', TIMESTAMP '2025-01-03 09:45:00', 3, 9.0, 1, 104, 204, 1, 30.0, 5.0, 0.0, 36.0)
          ) AS t(VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count, trip_distance,
                 RatecodeID, PULocationID, DOLocationID, payment_type, fare_amount, tip_amount, tolls_amount, total_amount)
        ) TO '{src}' (FORMAT PARQUET)"""
    )
    store = MemoryStore()
    store.upload(str(src), config.RAW_BUCKET, config.raw_key("2025-01"))
    return store
