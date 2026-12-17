"""DAG de surveillance de la fraîcheur du streaming (issue #27)."""

import logging
from datetime import timedelta

import pendulum
from airflow.operators.python import PythonOperator

from airflow import DAG


def verifier_streaming():
    """Exécuter le contrôle de fraîcheur."""
    from common.fraicheur_streaming import controler_streaming

    controler_streaming()


def alerte_echec(context):
    """Signaler un problème de fraîcheur du streaming."""
    logging.getLogger(__name__).error(
        "ALERTE WikiPulse : surveillance du streaming en échec : %s",
        context.get("exception"),
    )


with DAG(
    dag_id="wikipulse_streaming_health",
    description="Surveillance de la fraîcheur du streaming WikiPulse",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "ashura-mane",
        "retries": 0,
        "execution_timeout": timedelta(seconds=60),
        "on_failure_callback": alerte_echec,
    },
    tags=["wikipulse", "streaming", "surveillance"],
) as dag:

    surveillance = PythonOperator(
        task_id="verifier_fraicheur_streaming",
        python_callable=verifier_streaming,
    )
