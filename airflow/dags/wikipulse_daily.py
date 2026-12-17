"""DAG quotidien WikiPulse (issue #25)."""

from __future__ import annotations

import logging
from datetime import timedelta

import pendulum
from airflow.operators.bash import BashOperator

from airflow import DAG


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


with DAG(
    dag_id="wikipulse_daily",
    description="Pipeline batch quotidien WikiPulse",
    start_date=pendulum.datetime(2026, 11, 1, 3, tz="UTC"),
    end_date=pendulum.datetime(2026, 11, 21, 3, tz="UTC"),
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

    ingestion = BashOperator(
        task_id="ingestion_pageviews",
        bash_command=(
            "cd /opt/wikipulse && "
            "python -m ingestion.pageviews --date {{ ds }}"
        ),
    )

    bronze = BashOperator(
        task_id="chargement_bronze",
        bash_command=(
            "/opt/spark/bin/spark-submit "
            "/opt/wikipulse/spark/batch/load_bronze_pageviews.py "
            "--date {{ ds }}"
        ),
    )

    silver = BashOperator(
        task_id="transformation_silver",
        bash_command=(
            "/opt/spark/bin/spark-submit "
            "/opt/wikipulse/spark/batch/silver_pageviews.py "
            "--date {{ ds }}"
        ),
    )

    gold = BashOperator(
        task_id="transformation_gold",
        bash_command=(
            "/opt/spark/bin/spark-submit "
            "/opt/wikipulse/spark/batch/silver_to_gold.py "
            "--date {{ ds }}"
        ),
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
