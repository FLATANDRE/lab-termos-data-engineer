import json

from lab import config
from lab.pipeline import run_partition, run_partition_naive
from lab.store import DryRunStore

DAY = "2025-01-01"


def curated_objects(store):
    return {k: store.get_bytes(config.CURATED_BUCKET, k) for k in store.list_keys(config.CURATED_BUCKET)}


def test_rejeita_linhas_invalidas(raw_store):
    r = run_partition(raw_store, DAY)
    assert r["rows_in_day"] == 4
    assert r["rows"] == 2  # 1 com dropoff antes do pickup, 1 com tarifa negativa
    assert r["rejected_by_reason"] == {"dropoff_antes_do_pickup": 1, "tarifa_negativa": 1}


def test_reexecutar_n_vezes_gera_o_mesmo_resultado(raw_store):
    run_partition(raw_store, DAY)
    primeiro = curated_objects(raw_store)
    for _ in range(3):
        r = run_partition(raw_store, DAY)
        assert r["action"] == "NOOP_IDENTICO"
    assert curated_objects(raw_store) == primeiro  # bytes idênticos, mesmas chaves
    assert len(primeiro) == 2  # 1 parquet + 1 manifesto, sem duplicatas


def test_manifesto_e_deterministico_e_sem_timestamp(raw_store):
    run_partition(raw_store, DAY)
    manifest = json.loads(raw_store.get_bytes(config.CURATED_BUCKET, config.manifest_key(DAY)))
    assert not any("time" in k or "at" == k[-2:] for k in manifest)
    assert manifest["rows"] == 2


def test_dry_run_nao_escreve_nada(raw_store):
    antes = set(raw_store.list_keys(config.CURATED_BUCKET))
    r = run_partition(DryRunStore(raw_store), DAY)
    assert r["dry_run"] is True and r["action"] == "CREATE"
    assert set(raw_store.list_keys(config.CURATED_BUCKET)) == antes == set()
    destinos = [w["destino"] for w in r["escritas_que_seriam_feitas"]]
    assert f"s3://curated/{config.data_key(DAY)}" in destinos
    assert f"s3://curated/{config.manifest_key(DAY)}" in destinos


def test_dry_run_prediz_o_que_a_execucao_real_faz(raw_store):
    assert run_partition(DryRunStore(raw_store), DAY)["action"] == "CREATE"
    run_partition(raw_store, DAY)
    assert run_partition(DryRunStore(raw_store), DAY)["action"] == "NOOP_IDENTICO"
    r = run_partition(DryRunStore(raw_store), DAY, "v2")
    assert r["action"] == "OVERWRITE" and r["versao_antes"] == "v1"


def test_backfill_de_nova_versao_sobrescreve_sem_duplicar(raw_store):
    run_partition(raw_store, DAY, "v1")
    run_partition(raw_store, DAY, "v2")
    run_partition(raw_store, DAY, "v2")
    manifest = json.loads(raw_store.get_bytes(config.CURATED_BUCKET, config.manifest_key(DAY)))
    assert manifest["transform_version"] == "v2" and "tip_pct" in manifest["columns"]
    assert len(curated_objects(raw_store)) == 2


def test_raw_ausente_nao_quebra_o_dry_run(raw_store):
    r = run_partition(DryRunStore(raw_store), "2025-02-10")
    assert r["action"] == "RAW_AUSENTE"


def test_pipeline_ingenuo_duplica(raw_store):
    run_partition_naive(raw_store, DAY)
    run_partition_naive(raw_store, DAY)
    assert len(raw_store.list_keys(config.NAIVE_BUCKET)) == 2  # dois arquivos para o mesmo dia
