"""DAG manuel : crée les tables Iceberg du groupe sur le serveur DataPulse (#32).

À lancer une fois, avant le premier batch et le streaming. Les scripts de sql/ ne contiennent que
des CREATE … IF NOT EXISTS : relancer le DAG ne modifie ni ne supprime aucune table existante.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG

RACINE = "/opt/datapulse/groupes/g3"
GROUPE = "g3"
# Scripts de sql/, dans l'ordre d'exécution. common/sql.py remplace lake.<zone> par lake.g3_<zone>.
SCRIPTS = ("bronze", "silver", "gold", "gold_indicateurs")

with DAG(
    dag_id="g3_creer_tables",
    description="Création des tables Iceberg bronze, silver et gold du groupe g3",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "maniangdieng",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["g3", "wikipulse", "tables"],
) as dag:
    taches = [
        SparkSubmitOperator(
            task_id=f"tables_{script}",
            application=f"{RACINE}/common/sql.py",
            application_args=[f"{RACINE}/sql/{script}.sql"],
            pool="spark",
            pool_slots=1,
            env_vars={"GROUPE": GROUPE, "PYTHONPATH": RACINE, "HADOOP_USER_NAME": GROUPE},
            deploy_mode="client",
            num_executors=1,
            executor_cores=1,
            total_executor_cores=1,
            executor_memory="1g",
            driver_memory="512m",
            name=f"g3_tables_{script}",
            verbose=False,
            do_xcom_push=False,
        )
        for script in SCRIPTS
    ]
    # L'une après l'autre : le pool n'a que deux places pour les six groupes.
    for tache, suivante in zip(taches, taches[1:], strict=False):
        tache >> suivante
