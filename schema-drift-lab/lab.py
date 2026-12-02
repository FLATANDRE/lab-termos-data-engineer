"""Laboratório educacional: Iris -> Bronze (CSV) -> contrato -> Iceberg Silver."""
from __future__ import annotations

import csv
import io
import json
import math
import os
import hashlib
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError
from pyiceberg.expressions import EqualTo
from pyiceberg.types import StringType

SOURCE = "https://archive.ics.uci.edu/ml/machine-learning-databases/iris/iris.data"
FIELDS = ["sepal_length_cm", "sepal_width_cm", "petal_length_cm", "petal_width_cm", "species"]
NUMERIC = FIELDS[:4]
SCENARIOS = {"base", "coluna_nova", "tipo", "removida", "renomeada"}
STATE = Path(os.getenv("LAB_STATE", str(Path(__file__).parent / ".lab-state"))).resolve()
STORAGE = os.getenv("LAB_STORAGE", "local")
BUCKET = "schema-drift-lab"
TABLE = "silver.iris"


def state_init():
    STATE.mkdir(parents=True, exist_ok=True)


def s3_client():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://silo:9000"),
                        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "labadmin"),
                        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "lab-password-123"),
                        region_name="us-east-1", config=Config(s3={"addressing_style": "path"}))


def prepare_storage():
    state_init()
    if STORAGE == "s3":
        from botocore.exceptions import ClientError
        client = s3_client()
        try:
            client.head_bucket(Bucket=BUCKET)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") not in {"404", "NoSuchBucket", "NotFound"}:
                raise
            client.create_bucket(Bucket=BUCKET)
    elif STORAGE != "local":
        raise ValueError(f"LAB_STORAGE desconhecido: {STORAGE}")


def put(key: str, data: bytes):
    if STORAGE == "s3":
        s3_client().put_object(Bucket=BUCKET, Key=key, Body=data)
    else:
        path = STATE / "objects" / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


def get(key: str) -> bytes:
    if STORAGE == "s3":
        return s3_client().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return (STATE / "objects" / key).read_bytes()


def catalog():
    state_init()
    props = {"type": "sql", "uri": f"sqlite:///{(STATE / 'catalog.db').as_posix()}",
             "warehouse": ("s3://" + BUCKET + "/warehouse" if STORAGE == "s3" else (STATE / "warehouse").as_posix()),
             "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"}
    if STORAGE == "s3":
        props.update({"s3.endpoint": os.getenv("S3_ENDPOINT", "http://silo:9000"),
                      "s3.access-key-id": os.getenv("S3_ACCESS_KEY", "labadmin"),
                      "s3.secret-access-key": os.getenv("S3_SECRET_KEY", "lab-password-123"),
                      "s3.region": "us-east-1"})
    return load_catalog("lab", **props)


def bronze(scenario: str):
    if scenario not in SCENARIOS:
        raise ValueError(f"Cenário inválido: {scenario}")
    prepare_storage()
    data = (Path(__file__).parent / "data" / "iris.data").read_bytes()
    if hashlib.sha256(data).hexdigest() != "6f608b71a7317216319b4d27b4d9bc84e6abd734eda7872b71a458569e2656c0":
        raise ValueError("Hash da cópia Iris não corresponde ao dataset distribuído pelo laboratório")
    rows = [r for r in csv.reader(io.StringIO(data.decode("utf-8"))) if r]
    if len(rows) != 150 or any(len(r) != 5 for r in rows):
        raise ValueError("A fonte UCI não tem os 150 registros de 5 campos esperados")
    # Lotes didáticos fixos, não representam eventos ou datas reais.
    start = {"base": 0, "coluna_nova": 50, "tipo": 100, "removida": 100, "renomeada": 100}[scenario]
    records = []
    for i, row in enumerate(rows[start:start + 50], start=start + 1):
        record = {"record_id": str(i), "lote": scenario, **dict(zip(FIELDS, row))}
        if scenario == "coluna_nova":
            record["origem_coleta"] = "simulada"
        elif scenario == "tipo" and i == 101:
            record["sepal_length_cm"] = "desconhecido"
        elif scenario == "removida":
            record.pop("species")
        elif scenario == "renomeada":
            record["especie"] = record.pop("species")
        records.append(record)
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=list(records[0]))
    writer.writeheader()
    writer.writerows(records)
    key = f"bronze/{scenario}.csv"
    put(key, output.getvalue().encode("utf-8"))
    print(f"BRONZE: {key}: {len(records)} registros; armazenado sem impor o contrato Silver")
    return key


def arrow_csv(data: bytes):
    return pacsv.read_csv(pa.BufferReader(data))


def expected_schema():
    return pa.schema([pa.field("record_id", pa.int64()), pa.field("lote", pa.string()),
                      *(pa.field(name, pa.float64()) for name in NUMERIC), pa.field("species", pa.string())])


def quarantine(scenario: str, entries: list[dict]):
    key = f"quarentena/{scenario}.jsonl"
    put(key, b"".join((json.dumps(item, ensure_ascii=False) + "\n").encode("utf-8") for item in entries))
    print(f"QUARENTENA: {key}: {len(entries)} itens")


def silver(scenario: str, approve: bool = False):
    prepare_storage()
    incoming = arrow_csv(get(f"bronze/{scenario}.csv"))
    print("ESQUEMA RECEBIDO:\n", incoming.schema)
    cat = catalog()
    try:
        cat.create_namespace("silver")
    except NamespaceAlreadyExistsError:
        pass
    if not cat.table_exists(TABLE):
        if scenario != "base":
            raise ValueError("Execute o cenário base primeiro")
        cat.create_table(TABLE, schema=expected_schema())
    table = cat.load_table(TABLE)
    schema = table.schema().as_arrow()
    received = set(incoming.column_names)
    expected = set(schema.names)
    missing = expected - received
    # Campo aprovado é opcional: lotes antigos ou de outro produtor podem não contê-lo.
    missing.discard("origem_coleta")
    added = received - expected
    print(f"DETECÇÃO: adicionadas={sorted(added)}; ausentes={sorted(missing)}")
    if missing:
        quarantine(scenario, [{"erro": "campos obrigatórios ausentes", "campos": sorted(missing),
                               "bronze": f"bronze/{scenario}.csv"}])
        raise ValueError("Contrato rejeitado: campos obrigatórios ausentes; ver quarentena")
    if added:
        # Prova da rejeição do escritor Iceberg sem evolução prévia.
        try:
            table.append(incoming)
        except ValueError as exc:
            if "more columns" not in str(exc):
                raise
            print("ENFORCEMENT ICEBERG: escrita recusada:", str(exc)[:700])
        else:
            raise RuntimeError("A escrita inesperadamente aceitou coluna extra; interrompendo")
        if added != {"origem_coleta"} or not approve:
            raise ValueError("Coluna nova bloqueada; requer aprovação explícita do contrato")
        with table.update_schema() as update:
            update.add_column("origem_coleta", StringType(), "Campo simulado aprovado")
        print("EVOLUÇÃO EXPLÍCITA: origem_coleta adicionada ao esquema Iceberg")
        table = cat.load_table(TABLE)
        schema = table.schema().as_arrow()
    for name in NUMERIC:
        if not pa.types.is_floating(incoming.schema.field(name).type):
            print(f"ALERTA DE TIPO: {name}: recebido {incoming.schema.field(name).type}; esperado double")
    if scenario == "tipo":
        # Não omitir o campo opcional criado na execução anterior ao provar a falha.
        candidate = incoming
        if "origem_coleta" in schema.names and "origem_coleta" not in candidate.column_names:
            candidate = candidate.append_column("origem_coleta", pa.array([None] * len(candidate), type=pa.string()))
        try:
            table.append(candidate)
        except ValueError as exc:
            if "Mismatch in fields" not in str(exc):
                raise
            print("ENFORCEMENT ICEBERG: tipo incompatível recusado:", str(exc)[:700])
        else:
            raise RuntimeError("A escrita inesperadamente aceitou o tipo incompatível")
    good, bad = [], []
    for row in incoming.to_pylist():
        try:
            for name in NUMERIC:
                value = float(row[name])
                if not math.isfinite(value) or value <= 0:
                    raise ValueError(f"{name} deve ser positivo e finito")
                row[name] = value
            if not row.get("species"):
                raise ValueError("species é obrigatória")
            row.setdefault("origem_coleta", None)
            good.append(row)
        except (ValueError, TypeError) as exc:
            bad.append({"erro": str(exc), "registro": row})
    quarantine(scenario, bad)
    if not good:
        raise ValueError("Nenhum registro válido")
    # O contrato converte tipos validáveis; nunca manda valor inválido como null para Silver.
    normalized = pa.Table.from_pylist(good, schema=schema)
    # Substitui apenas o lote deste cenário (retry sequencial); não é controle de concorrência.
    table.overwrite(normalized, overwrite_filter=EqualTo("lote", scenario))
    table = cat.load_table(TABLE)
    result = table.scan().to_arrow()
    print(f"SILVER: lote={scenario}, válidos={len(good)}, rejeitados={len(bad)}, total={len(result)}")
    print("ESQUEMA ICEBERG:\n", table.schema())
    print("SNAPSHOTS:\n", table.inspect.snapshots().to_pylist())
    print("AMOSTRA:", result.slice(0, 3).to_pylist())
    return {"validos": len(good), "rejeitados": len(bad), "total": len(result)}


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=sorted(SCENARIOS))
    parser.add_argument("--aprovar-coluna", action="store_true")
    args = parser.parse_args()
    bronze(args.scenario)
    silver(args.scenario, args.aprovar_coluna)


if __name__ == "__main__":
    main()
