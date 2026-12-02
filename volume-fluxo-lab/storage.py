"""Armazenamento local/SILO e catálogo SQL do Iceberg para o laboratório."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

STATE = Path(os.getenv("LAB_STATE", str(Path(__file__).parent / ".lab-state"))).resolve()
STORAGE = os.getenv("LAB_STORAGE", "local")
BUCKET = "volume-fluxo-lab"
SHA256 = "6f608b71a7317216319b4d27b4d9bc84e6abd734eda7872b71a458569e2656c0"


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://silo:9000"),
                        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "labadmin"),
                        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "lab-password-123"),
                        region_name="us-east-1", config=Config(s3={"addressing_style": "path"}))


def initialize():
    STATE.mkdir(parents=True, exist_ok=True)
    (STATE / "spark-events").mkdir(exist_ok=True)
    if STORAGE == "s3":
        from botocore.exceptions import ClientError
        client = s3()
        try:
            client.head_bucket(Bucket=BUCKET)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") not in {"404", "NoSuchBucket", "NotFound"}:
                raise
            client.create_bucket(Bucket=BUCKET)
    elif STORAGE != "local":
        raise ValueError(f"LAB_STORAGE inválido: {STORAGE}")


def put(key, data):
    if STORAGE == "s3":
        s3().put_object(Bucket=BUCKET, Key=key, Body=data)
    else:
        path = STATE / "objects" / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


def get(key):
    if STORAGE == "s3":
        return s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return (STATE / "objects" / key).read_bytes()


def write_json(key, obj):
    put(key, json.dumps(obj, indent=2, ensure_ascii=False).encode("utf-8"))
    print(f"ARTEFATO: {key}")


def prepare():
    initialize()
    data = (Path(__file__).parent / "data" / "iris.data").read_bytes()
    if hashlib.sha256(data).hexdigest() != SHA256:
        raise ValueError("Hash da fonte Iris divergente")
    put("bronze/iris.data", data)
    print("Fonte UCI verificada e armazenada em bronze/iris.data")


def catalog():
    from pyiceberg.catalog import load_catalog
    initialize()
    props = {"type": "sql", "uri": f"sqlite:///{(STATE / 'catalog.db').as_posix()}",
             "warehouse": "s3://" + BUCKET + "/warehouse" if STORAGE == "s3" else (STATE / "warehouse").as_posix(),
             "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"}
    if STORAGE == "s3":
        props.update({"s3.endpoint": os.getenv("S3_ENDPOINT", "http://silo:9000"),
                      "s3.access-key-id": os.getenv("S3_ACCESS_KEY", "labadmin"),
                      "s3.secret-access-key": os.getenv("S3_SECRET_KEY", "lab-password-123"),
                      "s3.region": "us-east-1"})
    return load_catalog("lab", **props)


def publish_metrics(run_key):
    import pyarrow as pa
    from pyiceberg.exceptions import NamespaceAlreadyExistsError
    from pyiceberg.expressions import EqualTo
    cat = catalog()
    try:
        cat.create_namespace("resultados")
    except NamespaceAlreadyExistsError:
        pass
    schema = pa.schema([pa.field("execucao", pa.string()), pa.field("experimento", pa.string()),
                        pa.field("cenario", pa.string()), pa.field("metrica", pa.string()),
                        pa.field("valor", pa.float64())])
    if not cat.table_exists("resultados.metricas"):
        cat.create_table("resultados.metricas", schema=schema)
    entries = []
    for experiment in ("skew", "backpressure"):
        payload = json.loads(get(f"resultados/{run_key}/{experiment}.json"))
        for scenario, metrics in payload["metricas"].items():
            for name, value in metrics.items():
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    entries.append({"execucao": run_key, "experimento": experiment, "cenario": scenario,
                                    "metrica": name, "valor": float(value)})
    table = cat.load_table("resultados.metricas")
    table.overwrite(pa.Table.from_pylist(entries, schema=schema), overwrite_filter=EqualTo("execucao", run_key))
    table = cat.load_table("resultados.metricas")
    print(f"ICEBERG resultados.metricas: {len(entries)} métricas da execução {run_key}; "
          f"{table.scan().to_arrow().num_rows} métricas no total")
    return len(entries)
