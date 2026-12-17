"""DAG quotidien WikiPulse (issue #25)."""

from __future__ import annotations

import logging
from datetime import timedelta

import pendulum
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from airflow import DAG

WORKER = "wikipulse-spark-worker"
SUBMIT = "/opt/spark/bin/spark-submit"
JOBS = "/opt/wikipulse/spark/batch"


def alerte_echec(context):
    """Signaler l'échec définitif d'une tâche."""
    ti = context["task_instance"]

    logging.getLogger(__name__).error(
        "ALERTE WikiPulse : DAG=%s, tâche=%s, exécution=%s, erreur=%s",
        ti.dag_id,
        ti.task_id,
        ti.run_id,
        context.get("exception"),
    )


def executer_dans(conteneur: str, commande: list[str]) -> None:
    """Exécuter une commande dans un conteneur existant."""
    import docker

    client = docker.from_env()
    try:
        resultat = client.containers.get(conteneur).exec_run(commande)
    finally:
        client.close()

    logging.getLogger(__name__).info(
        "%s", resultat.output.decode("utf-8", "replace")
    )

    if resultat.exit_code != 0:
        raise RuntimeError(
            f"{' '.join(commande)} : "
            f"code {resultat.exit_code} dans {conteneur}"
        )


def tache_spark(task_id: str, script: str) -> PythonOperator:
    """Créer une tâche Spark exécutée dans le worker existant."""
    return PythonOperator(
        task_id=task_id,
        python_callable=executer_dans,
        op_args=[
            WORKER,
            [SUBMIT, f"{JOBS}/{script}", "--date", "{{ ds }}"],
        ],
    )


with DAG(
    dag_id="wikipulse_daily",
    description="Pipeline batch quotidien WikiPulse",
    start_date=pendulum.datetime(2026, 11, 1, 3, tz="UTC"),
    end_date=pendulum.datetime(2026, 11, 14, 3, tz="UTC"),
    schedule="0 3 * * *",
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "ashura-mane",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": alerte_echec,
    },
    tags=["wikipulse", "batch"],
) as dag:

    # À adapter après résolution de l'ingestion WebHDFS (#11).
    ingestion = BashOperator(
        task_id="ingestion_pageviews",
        bash_command=(
            "cd /opt/wikipulse && "
            "python -m ingestion.pageviews --date {{ ds }}"
        ),
    )

    bronze = tache_spark(
        "chargement_bronze",
        "load_bronze_pageviews.py",
    )

    silver = tache_spark(
        "transformation_silver",
        "silver_pageviews.py",
    )

    gold = tache_spark(
        "transformation_gold",
        "silver_to_gold.py",
    )

    qualite = BashOperator(
        task_id="controles_qualite",
        bash_command=(
            "/opt/spark/bin/spark-submit "
            "/opt/wikipulse/spark/batch/controles_qualite.py "
            "--date {{ ds }}"
        ),
    )

    ingestion >> bronze >> silver >> gold >> qualite
