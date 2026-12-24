"""Surveillance de la fraîcheur du streaming sur DataPulse (#27, #97)."""

import logging
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

RACINE = "/opt/datapulse/groupes/g3"


def alerte_echec(context):
    """Signaler l'échec sans afficher de paramètres ou de secrets."""
    ti = context["task_instance"]
    logging.getLogger(__name__).error(
        "ALERTE WikiPulse : DAG=%s, tâche=%s, exécution=%s",
        ti.dag_id, ti.task_id, ti.run_id,
    )


with DAG(
    dag_id="g3_fraicheur_streaming",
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
    tags=["g3", "wikipulse", "streaming", "surveillance"],
) as dag:
    surveillance = BashOperator(
        task_id="verifier_fraicheur_streaming",
        bash_command=(
            "python -c 'from common.fraicheur_streaming import "
            "controler_streaming; controler_streaming()'"
        ),
        cwd=RACINE,
        env={
            "GROUPE": "g3",
            "ES_PASSWORD": "{{ var.value.g3_es_password }}",
        },
        append_env=True,
        do_xcom_push=False,
    )
