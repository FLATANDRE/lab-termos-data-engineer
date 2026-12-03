"""Pipelines de partição diária: versão IDEMPOTENTE (com dry run) e versão INGÊNUA."""
from __future__ import annotations

import json
import os
import tempfile
import uuid

from . import config
from .ingest import month_of
from .store import DryRunStore
from .transform import process_day


def _manifest(day, version, result, source_key, source_bytes) -> dict:
    """Manifesto determinístico: nenhum timestamp, nenhum uuid. Mesma entrada => mesmo bytes."""
    return {
        "dt": day,
        "transform_version": version,
        "rows": result.rows_valid,
        "rows_in_day": result.rows_in_day,
        "rows_rejected": result.rows_rejected,
        "rejected_by_reason": result.rejected_by_reason,
        "columns": result.columns,
        "logical_checksum": result.logical_checksum,
        "file_sha256": result.file_sha256,
        "source": {"key": source_key, "bytes": source_bytes},
    }


def _classify(existing: dict | None, new: dict) -> str:
    if existing is None:
        return "CREATE"
    same = (
        existing.get("logical_checksum") == new["logical_checksum"]
        and existing.get("transform_version") == new["transform_version"]
    )
    return "NOOP_IDENTICO" if same else "OVERWRITE"


def run_partition(store, day: str, version: str = "v1") -> dict:
    """Processa UMA partição diária de forma idempotente.

    - A chave de saída é determinística (trips/dt=<dia>/part-0000.parquet).
    - Escreve primeiro o dado e por último o manifesto (marcador de commit).
    - Com DryRunStore, executa tudo igual, exceto as escritas, e devolve o plano.
    """
    dry = isinstance(store, DryRunStore)
    month = month_of(day)
    src_key = config.raw_key(month)
    report: dict = {"dt": day, "transform_version": version, "dry_run": dry}

    if not store.exists(config.RAW_BUCKET, src_key):
        report.update(action="RAW_AUSENTE", detalhe=f"s3://{config.RAW_BUCKET}/{src_key} não existe; rode `make seed` ou o DAG sem dry run")
        return report

    src_bytes = store.size(config.RAW_BUCKET, src_key)
    existing_raw = store.get_bytes(config.CURATED_BUCKET, config.manifest_key(day))
    existing = json.loads(existing_raw) if existing_raw else None

    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, "src.parquet")
        out = os.path.join(tmp, "out.parquet")
        store.download(config.RAW_BUCKET, src_key, src)
        result = process_day(src, day, version, out)
        manifest = _manifest(day, version, result, src_key, src_bytes)
        action = _classify(existing, manifest)
        report.update(action=action, rows=result.rows_valid, rows_in_day=result.rows_in_day,
                      rows_rejected=result.rows_rejected, rejected_by_reason=result.rejected_by_reason,
                      logical_checksum=result.logical_checksum)
        if existing:
            report["rows_antes"] = existing.get("rows")
            report["versao_antes"] = existing.get("transform_version")
        # 1) dado  2) manifesto por último (commit)
        store.upload(out, config.CURATED_BUCKET, config.data_key(day))
        store.put_bytes(
            json.dumps(manifest, sort_keys=True, indent=2).encode(),
            config.CURATED_BUCKET, config.manifest_key(day),
        )

    if dry:
        report["escritas_que_seriam_feitas"] = [w.as_dict() for w in store.intended]
    return report


def run_partition_naive(store, day: str) -> dict:
    """VERSÃO INGÊNUA (anti-padrão didático): append com nome aleatório + coluna now().

    Cada execução adiciona um arquivo novo. Reexecutar = duplicar dados.
    """
    src_key = config.raw_key(month_of(day))
    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, "src.parquet")
        out = os.path.join(tmp, "out.parquet")
        store.download(config.RAW_BUCKET, src_key, src)
        result = process_day(src, day, "v1", out, add_ingested_at=True)
        key = f"{config.partition_prefix(day)}part-{uuid.uuid4().hex[:8]}.parquet"
        store.upload(out, config.NAIVE_BUCKET, key)
    return {"dt": day, "rows_gravadas": result.rows_valid, "arquivo": key}
