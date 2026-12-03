# Atalhos do laboratório. Rode `make help`.
DAG      ?= taxi_idempotente
DE       ?= 2025-01-01
ATE      ?= 2025-01-07
COMPOSE  ?= docker compose
AF       = $(COMPOSE) exec -T airflow-scheduler

.PHONY: help setup up down reset ps logs seed unpause \
        passo1-backfill-dry passo2-pipeline-dry passo3-backfill passo4-reexecutar \
        passo5-dry-v2 passo6-backfill-v2 ingenuo ingenuo-reexecutar check test

help:
	@grep -E '^[a-z0-9-]+:.*##' Makefile | sed 's/:.*##/  -/' | column -t -s '-'

setup: ## Gera o .env com chaves novas (Fernet e JWT)
	./scripts/setup.sh

up: setup ## Sobe SILO + Postgres + Airflow 3.4.0 (build na primeira vez)
	$(COMPOSE) up -d --build
	@echo "Airflow:  http://localhost:8080  (usuário/senha do .env, padrão airflow/airflow)"
	@echo "SILO:     http://localhost:9001  (usuário/senha do .env)"

down: ## Para tudo (mantém os dados)
	$(COMPOSE) down

reset: ## Apaga TUDO (containers, volumes e logs). Use para refazer a demonstração do zero
	$(COMPOSE) down -v
	rm -rf logs/*

ps: ## Estado dos serviços
	$(COMPOSE) ps

logs: ## Logs do scheduler
	$(COMPOSE) logs -f airflow-scheduler

seed: ## Baixa 2025-01 (NYC TLC Yellow Taxi, ~59 MB) para o bucket raw do SILO
	$(AF) python /opt/airflow/scripts/seed_raw.py 2025-01

unpause: ## Despausa os dois DAGs (necessário para o scheduler executar as runs do backfill)
	$(AF) airflow dags unpause taxi_idempotente
	$(AF) airflow dags unpause taxi_ingenuo

passo1-backfill-dry: ## DRY RUN do backfill: só lista as datas que seriam criadas
	./scripts/backfill.sh $(DAG) $(DE) $(ATE) completed '{}' --dry-run

passo2-pipeline-dry: ## DRY RUN do pipeline: roda tudo, mas não escreve nada (conf dry_run=true)
	./scripts/backfill.sh $(DAG) $(DE) $(ATE) completed '{"dry_run": true}'

passo3-backfill: ## Backfill REAL do período (conf dry_run=false explícito)
	./scripts/backfill.sh $(DAG) $(DE) $(ATE) completed '{"dry_run": false}'

passo4-reexecutar: ## Reexecuta o mesmo período: resultado idêntico (NOOP_IDENTICO nos logs)
	./scripts/backfill.sh $(DAG) $(DE) $(ATE) completed '{"dry_run": false}'

passo5-dry-v2: ## DRY RUN da regra v2: o plano mostra OVERWRITE
	./scripts/backfill.sh $(DAG) $(DE) $(ATE) completed '{"dry_run": true, "transform_version": "v2"}'

passo6-backfill-v2: ## Backfill REAL com a regra v2 (sobrescreve as partições, sem duplicar)
	./scripts/backfill.sh $(DAG) $(DE) $(ATE) completed '{"dry_run": false, "transform_version": "v2"}'

ingenuo: ## Backfill do DAG INGÊNUO (primeira vez)
	./scripts/backfill.sh taxi_ingenuo 2025-01-01 2025-01-03 none '{}'

ingenuo-reexecutar: ## Reexecuta o DAG ingênuo: dados DUPLICADOS
	./scripts/backfill.sh taxi_ingenuo 2025-01-01 2025-01-03 completed '{}'

check: ## Compara curated (idempotente) x naive (ingênuo) por dia
	$(AF) python /opt/airflow/scripts/check.py

test: ## Testes unitários (rodam no container, sem precisar de rede nem de SILO)
	$(COMPOSE) run --rm --no-deps -v $(PWD)/tests:/opt/airflow/tests --entrypoint bash airflow-scheduler \
	  -c "pip install -q pytest && python -m pytest -q /opt/airflow/tests"
