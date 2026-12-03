"""Ingestão da camada raw: baixa o arquivo mensal da TLC para o SILO (uma única vez)."""
from __future__ import annotations

import os
import tempfile
import urllib.error
import urllib.request

from . import config

UA = {"User-Agent": "lab-bloco1/1.0 (+educacional)"}


def month_of(day: str) -> str:
    return day[:7]


def is_published(month: str) -> bool:
    """A TLC publica com alguns meses de atraso; meses futuros respondem 403/404."""
    req = urllib.request.Request(config.TLC_URL.format(month=month), method="HEAD", headers=UA)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status == 200
    except urllib.error.HTTPError:
        return False


def _download(url: str, dest: str) -> int:
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=120) as resp, open(dest, "wb") as out:
        total = 0
        while chunk := resp.read(1 << 20):
            out.write(chunk)
            total += len(chunk)
    return total


def ensure_raw(store, month: str, published=is_published, download=_download) -> dict:
    """Idempotente: se o objeto já existe, não faz nada. Em dry run, só reporta o que faria."""
    key = config.raw_key(month)
    if store.exists(config.RAW_BUCKET, key):
        return {"month": month, "status": "EXISTS", "key": key}
    if not published(month):
        return {"month": month, "status": "NOT_PUBLISHED", "key": key}
    if getattr(store, "dry_run", False):  # dry run: não baixa 50+ MB só para simular
        return {"month": month, "status": "WOULD_DOWNLOAD", "key": key, "url": config.TLC_URL.format(month=month)}
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "raw.parquet")
        size = download(config.TLC_URL.format(month=month), path)
        store.upload(path, config.RAW_BUCKET, key)  # no DryRunStore, só registra
    return {"month": month, "status": "DOWNLOADED", "key": key, "bytes": size}
