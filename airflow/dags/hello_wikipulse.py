"""DAG de démonstration WikiPulse (issue #6).

Un seul task Bash qui affiche un message. Sert à vérifier que le scheduler
Airflow exécute bien les DAG montés depuis infra/airflow/dags/.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

with DAG(
    dag_id="hello_wikipulse",
    description="DAG de démonstration WikiPulse",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # déclenchement manuel uniquement
    catchup=False,
    default_args={
        "owner": "ashura-mane",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["wikipulse", "demo"],
) as dag:
    dire_bonjour = BashOperator(
        task_id="dire_bonjour",
        bash_command='echo "Bonjour WikiPulse depuis Airflow à $(date -u +%Y-%m-%dT%H:%M:%SZ)"',
    )
