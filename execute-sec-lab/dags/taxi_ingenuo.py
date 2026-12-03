"""DAG INGÊNUA (anti-padrão didático) para contrastar com `taxi_idempotente`.

Problemas propositais:
- nome do arquivo com uuid: cada execução ADICIONA um arquivo (append cego);
- coluna ingested_at = now(): saída não determinística;
- sem manifesto, sem dry run.
Reexecutar um dia (clear) ou fazer backfill com reprocess "completed" DUPLICA os dados.
"""
from __future__ import annotations

import logging
from datetime import datetime

from airflow.exceptions import AirflowSkipException
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import DAG, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

from lab import config
from lab.ingest import ensure_raw, month_of
from lab.pipeline import run_partition_naive
from lab.store import S3Store

log = logging.getLogger(__name__)

with DAG(
    dag_id="taxi_ingenuo",
    description="ANTI-PADRÃO: append com nome aleatório (duplica ao reexecutar)",
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=datetime(2025, 1, 1),
    end_date=datetime(2025, 3, 1),
    catchup=False,
    max_active_runs=3,
    tags=["lab", "bloco1", "anti-padrao"],
) as dag:

    @task(max_active_tis_per_dag=1)
    def load_day() -> dict:
        ctx = get_current_context()
        day = ctx["data_interval_start"].strftime("%Y-%m-%d")
        store = S3Store(S3Hook(aws_conn_id=config.AIRFLOW_CONN_ID).get_conn())
        raw = ensure_raw(store, month_of(day))
        if raw["status"] == "NOT_PUBLISHED":
            raise AirflowSkipException("mês não publicado")
        result = run_partition_naive(store, day)
        log.info("Gravado (ingênuo): %s", result)
        return result

    load_day()
