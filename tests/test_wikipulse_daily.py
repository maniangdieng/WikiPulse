"""Tests unitaires de l'exécution Docker du DAG quotidien (#25)."""

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest


@pytest.fixture
def dag_module(monkeypatch):
    """Charger le DAG sans installer Airflow ni démarrer Docker."""
    modules = (
        "pendulum",
        "airflow",
        "airflow.operators",
        "airflow.operators.bash",
        "airflow.operators.python",
    )

    for nom in modules:
        monkeypatch.setitem(sys.modules, nom, MagicMock())

    chemin = (
        Path(__file__).resolve().parents[1]
        / "airflow"
        / "dags"
        / "wikipulse_daily.py"
    )

    spec = importlib.util.spec_from_file_location(
        "wikipulse_daily_test", chemin
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    return module


@pytest.fixture
def client_docker(monkeypatch):
    """Simuler le SDK Docker et son client."""
    docker = MagicMock()
    client = docker.from_env.return_value

    monkeypatch.setitem(sys.modules, "docker", docker)

    return client


def test_execution_reussie(dag_module, client_docker):
    """Une commande réussie ferme le client Docker."""
    conteneur = client_docker.containers.get.return_value
    conteneur.exec_run.return_value = SimpleNamespace(
        exit_code=0,
        output=b"Execution reussie",
    )

    commande = ["spark-submit", "job.py"]

    dag_module.executer_dans(
        "wikipulse-spark-worker", commande
    )

    client_docker.containers.get.assert_called_once_with(
        "wikipulse-spark-worker"
    )
    conteneur.exec_run.assert_called_once_with(commande)
    client_docker.close.assert_called_once_with()


def test_code_retour_non_nul(dag_module, client_docker):
    """Un code non nul provoque un échec de la tâche."""
    conteneur = client_docker.containers.get.return_value
    conteneur.exec_run.return_value = SimpleNamespace(
        exit_code=1,
        output=b"Erreur Spark",
    )

    with pytest.raises(RuntimeError, match="code 1"):
        dag_module.executer_dans(
            "wikipulse-spark-worker",
            ["spark-submit", "job.py"],
        )

    client_docker.close.assert_called_once_with()


def test_exception_docker(dag_module, client_docker):
    """Une exception Docker ne laisse pas le client ouvert."""
    conteneur = client_docker.containers.get.return_value
    conteneur.exec_run.side_effect = ConnectionError(
        "Docker indisponible"
    )

    with pytest.raises(
        ConnectionError, match="Docker indisponible"
    ):
        dag_module.executer_dans(
            "wikipulse-spark-worker",
            ["spark-submit", "job.py"],
        )

    client_docker.close.assert_called_once_with()
