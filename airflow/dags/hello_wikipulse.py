"""DAG manuel de démonstration WikiPulse (#6, #97)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="g3_hello_wikipulse",
    description="DAG de démonstration WikiPulse",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "ashura-mane",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["g3", "wikipulse", "demo"],
) as dag:
    dire_bonjour = BashOperator(
        task_id="dire_bonjour",
        bash_command='echo "Bonjour WikiPulse depuis Airflow à $(date -u +%Y-%m-%dT%H:%M:%SZ)"',
        env={"GROUPE": "g3"},
        append_env=True,
        do_xcom_push=False,
    )
