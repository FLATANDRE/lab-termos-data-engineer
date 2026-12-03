"""DAG idempotente com suporte a DRY RUN e a BACKFILL.

Uma partição = um dia (data_interval_start). Reexecutar o mesmo dia produz o MESMO resultado.

Parâmetros (aparecem no formulário de Trigger e podem ser passados em um backfill via dag_run_conf):
- dry_run (bool): executa tudo, exceto as escritas, e devolve o plano.
- transform_version ("v1" | "v2"): versão da regra de transformação.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime

from airflow.exceptions import AirflowSkipException
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

from lab import config
from lab.ingest import ensure_raw, month_of
from lab.pipeline import run_partition
from lab.store import DryRunStore, S3Store

log = logging.getLogger(__name__)


def _store(dry_run: bool):
    client = S3Hook(aws_conn_id=config.AIRFLOW_CONN_ID).get_conn()
    store = S3Store(client)
    return DryRunStore(store) if dry_run else store


with DAG(
    dag_id="taxi_idempotente",
    description="Partição diária idempotente (TLC Yellow Taxi) com dry run e backfill",
    # Intervalo de dados explícito: logical_date = início do intervalo (dia a ser processado).
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=datetime(2025, 1, 1),
    end_date=datetime(2025, 3, 1),  # a TLC publica com atraso; evita runs de datas sem dados
    catchup=False,
    max_active_runs=3,  # limita a concorrência de um backfill (vale por backfill também)
    params={
        "dry_run": Param(False, type="boolean", description="Se verdadeiro, NÃO escreve nada no SILO."),
        "transform_version": Param("v1", enum=["v1", "v2"], description="Versão da transformação."),
    },
    tags=["lab", "bloco1", "idempotencia", "backfill", "dry-run"],
) as dag:

    @task
    def resolve_day() -> dict:
        ctx = get_current_context()
        day = ctx["data_interval_start"].strftime("%Y-%m-%d")  # NUNCA datetime.now()
        params = ctx["params"]
        info = {"day": day, "month": month_of(day), "dry_run": bool(params["dry_run"]),
                "transform_version": params["transform_version"]}
        log.info("Partição alvo: %s", info)
        return info

    @task(max_active_tis_per_dag=1)  # evita dois runs baixando o mesmo mês ao mesmo tempo
    def ensure_raw_month(info: dict) -> dict:
        result = ensure_raw(_store(info["dry_run"]), info["month"])
        log.info("raw: %s", result)
        if result["status"] == "NOT_PUBLISHED":
            raise AirflowSkipException(f"Mês {info['month']} ainda não publicado pela TLC")
        return result

    @task
    def load_partition(info: dict, raw: dict) -> dict:
        store = _store(info["dry_run"])
        report = run_partition(store, info["day"], info["transform_version"])
        prefix = "[DRY-RUN] " if info["dry_run"] else ""
        log.info("%sRelatório da partição:\n%s", prefix, json.dumps(report, indent=2, ensure_ascii=False))
        return report

    info = resolve_day()
    raw = ensure_raw_month(info)
    load_partition(info, raw)
