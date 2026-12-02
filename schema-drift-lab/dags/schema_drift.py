"""DAG manual para os cenários do laboratório."""
from datetime import datetime, timezone

from airflow.sdk import dag, task, get_current_context


@dag(dag_id="schema_drift_iris", schedule=None, start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
     catchup=False, max_active_runs=1, tags=["demo", "iceberg", "schema-drift"])
def schema_drift_iris():
    @task
    def ingestao_bronze():
        from lab import bronze
        conf = get_current_context()["dag_run"].conf or {}
        scenario = conf.get("scenario", "base")
        bronze(scenario)
        return scenario

    @task
    def contrato_e_silver(scenario: str):
        from lab import silver
        conf = get_current_context()["dag_run"].conf or {}
        approve = conf.get("approve", False)
        if not isinstance(approve, bool):
            raise ValueError("approve deve ser booleano JSON: true ou false")
        silver(scenario, approve)

    contrato_e_silver(ingestao_bronze())


schema_drift_iris()
