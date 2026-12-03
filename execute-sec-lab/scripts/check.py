"""Compara o resultado dos dois pipelines por partição diária.

Lê apenas METADADOS dos Parquets (parquet_file_metadata), então é rápido.
Uso: python check.py [AAAA-MM-DD ...]
"""
import json
import os
import re
import sys
import tempfile
from collections import defaultdict

import duckdb

from lab import config
from lab.clients import silo_client
from lab.store import S3Store


def rows_of(store, bucket, key, tmp):
    path = os.path.join(tmp, "f.parquet")
    store.download(bucket, key, path)
    return duckdb.execute("SELECT sum(num_rows) FROM parquet_file_metadata(?)", [path]).fetchone()[0]


def collect(store, bucket, tmp):
    parts = defaultdict(lambda: {"arquivos": 0, "linhas": 0})
    for key in store.list_keys(bucket, "trips/"):
        m = re.search(r"dt=(\d{4}-\d{2}-\d{2})/(part-.*\.parquet)$", key)
        if m:
            p = parts[m.group(1)]
            p["arquivos"] += 1
            p["linhas"] += rows_of(store, bucket, key, tmp)
    return parts


def main(days):
    store = S3Store(silo_client())
    with tempfile.TemporaryDirectory() as tmp:
        good = collect(store, config.CURATED_BUCKET, tmp)
        naive = collect(store, config.NAIVE_BUCKET, tmp)
        all_days = sorted(set(good) | set(naive)) if not days else days
        print(f"{'dia':<12}{'IDEMPOTENTE (curated)':<30} {'INGÊNUO (naive)':<17}  veredito")
        print(f"{'':<12}{'arq':>5}{'linhas':>10}{'versão':>8}{'chk':>7} {'arq':>5}{'linhas':>10}")
        for d in all_days:
            g, n = good.get(d), naive.get(d)
            manifest = store.get_bytes(config.CURATED_BUCKET, config.manifest_key(d))
            man = json.loads(manifest) if manifest else {}
            ok_g = g and g["arquivos"] == 1 and g["linhas"] == man.get("rows")
            dup = n and man and n["linhas"] != man.get("rows")
            verdict = []
            if g:
                verdict.append("idempotente OK" if ok_g else "idempotente INCONSISTENTE")
            if n:
                verdict.append(f"ingênuo DUPLICADO ({n['linhas'] / max(man.get('rows', 1), 1):.1f}x)" if dup else "ingênuo ok (1 execução)")
            gtxt = f"{g['arquivos']:>5}{g['linhas']:>10}{man.get('transform_version', '-'):>8}{str(man.get('logical_checksum', '-'))[:6]:>7}" if g else f"{'-':>5}{'-':>10}{'-':>8}{'-':>7}"
            ntxt = f"{n['arquivos']:>5}{n['linhas']:>10}" if n else f"{'-':>5}{'-':>10}"
            print(f"{d:<12}{gtxt} {ntxt}  {'; '.join(verdict) or 'sem dados'}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
