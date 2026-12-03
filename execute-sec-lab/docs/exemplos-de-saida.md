# Exemplos de saída (capturados na validação com Airflow 3.4.0 e SILO RELEASE.2026-11-12)

## `make passo1-backfill-dry` (dry run do backfill)

```
    - reprocess_behavior = ReprocessBehavior.NONE
    - run_on_latest_version = True
Runs to be attempted:
| logical_date              | partition_key   | partition_date   |
| 2025-01-01 00:00:00+00:00 |                 |                  |
| 2025-01-02 00:00:00+00:00 |                 |                  |
| 2025-01-03 00:00:00+00:00 |                 |                  |
```

## Log do `load_partition` com `dry_run=true`

```
[DRY-RUN] Relatório da partição:
{
  "dt": "2025-01-03",
  "transform_version": "v1",
  "dry_run": true,
  "action": "CREATE",
  "rows": 88594,
  "rows_in_day": 91250,
  "rows_rejected": 2656,
  "rejected_by_reason": {"dropoff_antes_do_pickup": 3, "tarifa_negativa": 2645, "total_negativo": 8},
  "logical_checksum": "8784591835111149718",
  "escritas_que_seriam_feitas": [
    {"op": "upload", "destino": "s3://curated/trips/dt=2025-01-03/part-0000.parquet", "bytes": 1386695},
    {"op": "put",    "destino": "s3://curated/trips/dt=2025-01-03/_manifest.json", "bytes": 780}
  ]
}
```

## `make check` após o DAG ingênuo rodar duas vezes e o idempotente rodar o backfill v2

```
dia         IDEMPOTENTE (curated)          INGÊNUO (naive)    veredito
              arq    linhas  versão    chk   arq    linhas
2025-01-01      1     82431      v2 138460     2    164862  idempotente OK; ingênuo DUPLICADO (2.0x)
2025-01-02      1     82069      v2 107742     2    164138  idempotente OK; ingênuo DUPLICADO (2.0x)
2025-01-03      1     88594      v2 127990     2    177188  idempotente OK; ingênuo DUPLICADO (2.0x)
2025-01-04      1     94895      v2 559920     -         -  idempotente OK
2025-01-05      1     77261      v2 140137     -         -  idempotente OK
2025-01-06      1     78141      v2 156779     -         -  idempotente OK
2025-01-07      1     97654      v2 107499     -         -  idempotente OK
```

## Reexecução idempotente (logs do `load_partition`)

Dois backfills consecutivos de 7 dias com a mesma versão registraram `NOOP_IDENTICO` em todas as 14 execuções.

## Backfill concorrente

```
airflow.models.backfill.AlreadyRunningBackfill: Another backfill is running for Dag taxi_ingenuo. There can be only one running backfill per Dag.
```
