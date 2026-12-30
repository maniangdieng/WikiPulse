"""DAG temporaire de diagnostic : présence des variables Airflow du groupe g3.

Ce DAG sert uniquement à vérifier, depuis Airflow, que les variables de réglage du groupe
sont bien chargées sur le serveur. Il ne lit QUE les variables préfixées « g3_ » (les lire pour
un autre groupe serait une fraude) et n'affiche qu'un booléen de présence, JAMAIS la valeur
(un secret ne doit jamais apparaître dans un print ni dans un journal).

À supprimer une fois le test effectué.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Variable

# Variables de réglage attendues pour le groupe g3 (toutes préfixées g3_).
VARIABLES = ("g3_hash_salt", "g3_es_password", "g3_kafka_topic")


def verifier_variables() -> None:
    """Journalise, pour chaque variable g3_, si elle existe (True/False) sans révéler sa valeur."""
    for cle in VARIABLES:
        present = Variable.get(cle, default=None) is not None
        print(f"{cle} present: {present}")


with DAG(
    dag_id="g3_diagnostic",
    description="Diagnostic temporaire : présence des variables Airflow du groupe g3",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "maniangdieng"},
    tags=["g3", "wikipulse", "diagnostic"],
) as dag:
    PythonOperator(
        task_id="verifier_variables",
        python_callable=verifier_variables,
    )
