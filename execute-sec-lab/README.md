# Laboratório Bloco 1: Dry run, Idempotência e Backfill

Demonstração prática para o vídeo "6 termos de Engenharia de Dados", Bloco 1 (executar com segurança).
Um pipeline diário real, com dados públicos, que você pode rodar, reexecutar, reprocessar e simular sem medo.

| Item | Escolha |
|---|---|
| Orquestração | Apache Airflow 3.4.0 (imagem `apache/airflow:3.4.0-python3.12`) |
| Object storage | SILO `RELEASE.2026-11-12` (S3 compatível, fork do MinIO mantido pela Pigsty) |
| Processamento | DuckDB 2.0.0 (SQL sobre Parquet, sem cluster) |
| Dados | NYC TLC Yellow Taxi, Parquet mensal, acesso público e sem cadastro |
| Metadados do Airflow | PostgreSQL 16 |

## O que a demonstração mostra

| Conceito | Onde aparece no projeto |
|---|---|
| Dry run (2 níveis) | `airflow backfill create --dry-run` lista as datas; o parâmetro `dry_run=true` do DAG executa tudo, exceto as escritas, e devolve o plano (CREATE, NOOP_IDENTICO ou OVERWRITE) |
| Idempotência | `taxi_idempotente`: chave determinística, manifesto como marcador de commit, saída sem timestamp nem uuid. Reexecutar N vezes gera bytes idênticos |
| Anti-padrão | `taxi_ingenuo`: append com nome aleatório e `now()`. Reexecutar duplica os dados |
| Backfill | Período inteiro via CLI ou UI, com `reprocess-behavior`, concorrência limitada e reprocessamento por mudança de regra (`v1` para `v2`) |

## Arquitetura

```
 NYC TLC (CloudFront, Parquet mensal)
        │  ensure_raw_month (baixa uma única vez)
        ▼
 SILO  s3://raw/yellow/AAAA-MM/yellow_tripdata_AAAA-MM.parquet
        │  load_partition (DuckDB: filtra o dia, valida, transforma)
        ├──► s3://curated/trips/dt=AAAA-MM-DD/part-0000.parquet     (idempotente)
        │    s3://curated/trips/dt=AAAA-MM-DD/_manifest.json        (commit: linhas, checksum, versão)
        └──► s3://naive/trips/dt=AAAA-MM-DD/part-<uuid>.parquet     (ingênuo: acumula arquivos)
```

Regras de qualidade aplicadas (linhas rejeitadas são contadas no manifesto): dropoff antes do pickup, tarifa negativa, distância negativa, total negativo. Exemplo real de 2025-01-05: 79.624 corridas no dia, 77.261 válidas, 2.363 rejeitadas.

## Pré-requisitos

- Docker com Compose v2, 4 GB de RAM livres para o Docker, 2 CPUs e 10 GB de disco
- Acesso à internet (download de ~59 MB do arquivo de 2025-01 e das imagens)
- Portas livres: 8080 (Airflow), 9000 e 9001 (SILO)

## Início rápido

```bash
make up        # gera .env (chaves novas), constrói a imagem e sobe tudo
make seed      # baixa 2025-01 da TLC para o bucket raw do SILO
make unpause   # despausa os dois DAGs (o scheduler só executa runs de DAGs ativos)
```

- Airflow: http://localhost:8080 (usuário e senha em `.env`, padrão `airflow` / `airflow`)
- Console do SILO: http://localhost:9001 (usuário e senha do `.env`: `SILO_ROOT_USER` / `SILO_ROOT_PASSWORD`)

Para refazer a demonstração do zero: `make reset && make up`.

## Roteiro da demonstração (ordem sugerida para gravação)

Período padrão: 2025-01-01 a 2025-01-07 (altere com `DE=... ATE=...`).

### Ato 1. Dry run do backfill (o que seria feito?)
```bash
make passo1-backfill-dry
```
Lista as 7 execuções que o backfill criaria, sem criar nenhuma. Mostre também o efeito de `--reprocess-behavior none`: datas que já têm execução são omitidas da lista.

### Ato 2. Dry run do pipeline (e se eu rodasse de verdade?)
```bash
make passo2-pipeline-dry
make check
```
Abra um `load_partition` no Airflow e leia o log `[DRY-RUN] Relatório da partição`: ação prevista (`CREATE`), linhas válidas e rejeitadas por motivo, e a lista `escritas_que_seriam_feitas` (destinos e bytes). No console do SILO (ou no `make check`), o bucket `curated` continua vazio. O código é o mesmo da execução real; só a camada de escrita muda (`DryRunStore`).

### Ato 3. O anti-padrão (por que idempotência importa)
```bash
make ingenuo               # 3 dias, primeira execução
make ingenuo-reexecutar    # mesma coisa de novo
make check
```
O `check` mostra `ingênuo DUPLICADO (2.0x)`: dois arquivos por dia e o dobro de linhas.

### Ato 4. Backfill idempotente
```bash
make passo3-backfill       # carrega 7 dias
make passo4-reexecutar     # reexecuta os mesmos 7 dias
make check
```
Nos logs, a segunda passada informa `NOOP_IDENTICO` em todos os dias: mesmo checksum, mesmo manifesto byte a byte, um arquivo por dia.

### Ato 5. Mudança de regra: dry run e backfill de reprocessamento
```bash
make passo5-dry-v2         # plano: OVERWRITE (versão v1 para v2), nada é escrito
make passo6-backfill-v2    # reprocessa o período com a regra v2 (novas colunas tip_pct e avg_speed_mph)
make check                 # versão v2 em todas as partições, ainda 1 arquivo por dia
```
É o caso real de backfill: o passado precisa ser recalculado porque a regra mudou, e a idempotência garante que o resultado final é o esperado, sem lixo do processamento anterior.

## Armadilhas reais que o laboratório expõe

Todas foram observadas durante a validação com o Airflow 3.4.0.

1. Só pode haver um backfill ativo por DAG. O Airflow responde `AlreadyRunningBackfill` se você criar outro antes de o anterior terminar. `scripts/backfill.sh` espera e tenta de novo.
2. Com `--reprocess-behavior none`, datas que já têm DagRun são ignoradas, inclusive as de um dry run anterior. Depois de simular, use `completed` para executar de verdade.
3. Ao reprocessar com `completed`, o Airflow reaproveita os DagRuns existentes e mantém o `conf` antigo se você não passar `--dag-run-conf`. Por isso os alvos do Makefile sempre passam o conf explícito (`dry_run` true ou false).
4. `catchup=False` e `end_date` limitam o escopo: o DAG só vive em 2025-01-01 a 2025-03-01, então nada tenta processar meses ainda não publicados pela TLC.

## Como a idempotência foi construída

- Chave de saída determinística: `trips/dt=<dia>/part-0000.parquet`, nunca uuid.
- O dia vem de `data_interval_start`, nunca de `now()` (o timetable é `CronDataIntervalTimetable`, com intervalo explícito).
- Saída ordenada (`ORDER BY ALL`) e DuckDB com 1 thread: os mesmos dados geram o mesmo arquivo.
- Escrita em duas fases: primeiro o Parquet, por último o `_manifest.json` (marcador de commit). Leitores só devem confiar em partições com manifesto.
- Manifesto sem timestamp: registra linhas, rejeições, colunas, versão da transformação, checksum lógico (`bit_xor(hash(linha))`) e SHA-256 do arquivo.
- A mesma função decide a ação no dry run e na execução real (`CREATE`, `NOOP_IDENTICO` ou `OVERWRITE`), então o plano prevê o que realmente acontece.
- `ensure_raw_month` também é idempotente (só baixa se o objeto não existe) e usa `max_active_tis_per_dag=1` para que dois runs do backfill não baixem o mesmo mês ao mesmo tempo.

## Estrutura do projeto

```
docker-compose.yaml        SILO + Postgres + Airflow 3.4.0 (LocalExecutor)
Dockerfile, requirements.txt
Makefile                   atalhos dos atos da demonstração
dags/taxi_idempotente.py   DAG idempotente com dry_run e transform_version
dags/taxi_ingenuo.py       DAG anti-padrão
include/lab/               biblioteca: config, store (S3/Memory/DryRun), ingest, transform, pipeline
scripts/                   setup.sh, bootstrap_buckets.py, seed_raw.py, backfill.sh, check.py
tests/                     9 testes (idempotência, dry run, backfill, DAGs)
docs/exemplos-de-saida.md  saídas reais capturadas na validação
```

## Testes

```bash
make test                          # no container
# ou, fora do Docker:
pip install -r requirements-dev.txt && pytest -q
```

Os testes usam um `MemoryStore` e um mês sintético: não precisam de rede nem de SILO. Cobrem reexecução idêntica, dry run sem escrita, previsão do dry run, backfill de nova versão sem duplicar e a duplicação do pipeline ingênuo.

## Validação realizada

- Testado de ponta a ponta com Airflow 3.4.0 (`airflow standalone`) e o binário do SILO `RELEASE.2026-11-12`, usando os dados reais da TLC de 2025-01: dry run do backfill, dry run do pipeline, backfill de 7 dias, reexecução idêntica, mudança v1 para v2 e duplicação do DAG ingênuo. Testes unitários: 9 aprovados.
- O `docker-compose.yaml` foi escrito a partir do compose oficial do Airflow 3.4.0 e da documentação do SILO, mas o Docker não estava disponível no ambiente de construção; ele não foi executado. Se algo falhar na subida, comece por `make ps` e `docker compose logs silo airflow-init`.

## Solução de problemas

| Sintoma | Causa provável e correção |
|---|---|
| `silo-bootstrap` reinicia ou falha | SILO ainda não saudável ou senha com caracteres especiais. Use apenas letras e números em `SILO_ROOT_PASSWORD` |
| DAG não aparece | Aguarde o dag-processor (até 1 minuto) ou veja `docker compose logs airflow-dag-processor` |
| Runs ficam em `queued` | DAG pausado: rode `make unpause` |
| Triggerer inativo no Airflow | Verifique `docker compose ps airflow-triggerer` e suba com `docker compose up -d airflow-triggerer` |
| `RAW_AUSENTE` no relatório | Rode `make seed` (o dry run não baixa dados, só informa) |
| Outro mês | `docker compose exec airflow-scheduler python /opt/airflow/scripts/seed_raw.py 2025-02` e ajuste `DE`/`ATE` |
| Pouca memória | Feche outros containers; o Airflow pede 4 GB |

## Fontes e referências

- Apache Airflow, Backfill: https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html
- Apache Airflow, Best Practices (idempotência, `data_interval_start`, sem `now()`): https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html
- Apache Airflow, Running Airflow in Docker (base do compose): https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html
- Airflow 3.4.0, anúncio de versão: https://airflow.apache.org/blog/airflow-3.4.0/
- SILO (documentação e quickstart): https://silo.pgsty.com/ e https://github.com/pgsty/silo
- NYC TLC Trip Record Data: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- DuckDB, Parquet: https://duckdb.org/docs/2.0/data/parquet/overview.html
- Roteiro do vídeo (tópicos 2 a 4): arquivo `roteiro_video_termos_engenharia_de_dados.md`
