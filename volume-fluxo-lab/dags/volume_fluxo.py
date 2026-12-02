"""DAG manual para os experimentos de data skew e backpressure."""
from datetime import datetime, timezone
import hashlib

from airflow.sdk import dag, task, get_current_context


@dag(dag_id="volume_fluxo_iris", schedule=None, start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
     catchup=False, max_active_runs=1, tags=["skew", "backpressure", "spark"])
def volume_fluxo_iris():
    @task
    def ingestao():
        import storage
        context = get_current_context()
        run_key = hashlib.sha256(context["run_id"].encode()).hexdigest()[:16]
        storage.prepare()
        print(f"CHAVE DA EXECUÇÃO: {run_key}")
        return run_key

    @task
    def demonstrar_skew(run_key):
        import storage
        from skew import experiment
        directory = (storage.STATE / "spark-events").as_uri()
        result = experiment(storage.get("bronze/iris.data"), event_dir=directory)
        storage.write_json(f"resultados/{run_key}/skew.json", result)
        print("RESULTADO SKEW:", result)
        return run_key

    @task
    def demonstrar_backpressure(run_key):
        import storage
        from backpressure import experiment
        result = experiment(storage.get("bronze/iris.data"))
        storage.write_json(f"resultados/{run_key}/backpressure.json", result)
        print("RESULTADO BACKPRESSURE:", result)
        return run_key

    @task
    def publicar_iceberg(run_key):
        import storage
        storage.publish_metrics(run_key)

    publicar_iceberg(demonstrar_backpressure(demonstrar_skew(ingestao())))


volume_fluxo_iris()
