"""Alternativa local, sem Airflow e sem SILO."""
import argparse
import json
from pathlib import Path

import storage
from backpressure import experiment as backpressure
from skew import experiment as skew

parser = argparse.ArgumentParser()
parser.add_argument("scenario", choices=["backpressure", "skew", "tudo"])
parser.add_argument("--rows", type=int, default=300_000, help="número de eventos sintéticos")
args = parser.parse_args()
storage.prepare()
data = storage.get("bronze/iris.data")
run_key = "execucao-local"
if args.scenario in ("skew", "tudo"):
    result = skew(data, rows=args.rows, event_dir=(storage.STATE / "spark-events").as_uri())
    storage.write_json(f"resultados/{run_key}/skew.json", result)
    print(json.dumps(result, indent=2, ensure_ascii=False))
if args.scenario in ("backpressure", "tudo"):
    result = backpressure(data)
    storage.write_json(f"resultados/{run_key}/backpressure.json", result)
    print(json.dumps(result, indent=2, ensure_ascii=False))
if args.scenario == "tudo":
    storage.publish_metrics(run_key)
