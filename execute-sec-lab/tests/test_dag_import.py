"""Teste de integridade dos DAGs (requer Airflow instalado, como no container)."""
import os

import pytest

pytest.importorskip("airflow")


def test_dags_carregam_sem_erro():
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=os.path.join(os.path.dirname(__file__), "..", "dags"))
    assert not bag.import_errors, bag.import_errors
    assert {"taxi_idempotente", "taxi_ingenuo"} <= set(bag.dags)
