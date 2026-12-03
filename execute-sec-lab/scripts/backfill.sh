#!/usr/bin/env bash
# Cria um backfill no Airflow (dentro do container). O Airflow só permite UM backfill ativo por Dag;
# se houver outro rodando, este script espera e tenta de novo.
# Uso: scripts/backfill.sh <dag_id> <de> <ate> <none|failed|completed> '<json conf>' [--dry-run]
set -uo pipefail
cd "$(dirname "$0")/.."
dag="$1"; from="$2"; to="$3"; behavior="$4"; conf="${5:-{\}}"; extra="${6:-}"
for attempt in $(seq 1 40); do
  out=$(docker compose exec -T airflow-scheduler airflow backfill create \
        --dag-id "$dag" --from-date "$from" --to-date "$to" \
        --reprocess-behavior "$behavior" --dag-run-conf "$conf" --max-active-runs 3 $extra 2>&1)
  if grep -q "AlreadyRunningBackfill" <<<"$out"; then
    echo "Há outro backfill ativo para $dag; aguardando ($attempt/40)..."; sleep 5; continue
  fi
  grep -v -i -E "graphviz|py.warnings" <<<"$out" | tail -n 25
  exit 0
done
echo "Backfill anterior não terminou a tempo." >&2; exit 1
