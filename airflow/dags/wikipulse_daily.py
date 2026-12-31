"""DAG batch WikiPulse sur le serveur partagé DataPulse (#25, #26, #97)."""

from __future__ import annotations

import logging
from datetime import timedelta

import pendulum
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

RACINE = "/opt/datapulse/groupes/g3"
GROUPE = "g3"
POOL = "spark"


def alerte_echec(context):
    """Signaler l'échec définitif sans exposer le contenu de l'exception."""
    ti = context["task_instance"]
    logging.getLogger(__name__).error(
        "ALERTE WikiPulse : DAG=%s, tâche=%s, exécution=%s",
        ti.dag_id, ti.task_id, ti.run_id,
    )


def tache_spark(
    task_id: str, script: str, variables: dict[str, str] | None = None,
) -> SparkSubmitOperator:
    """Soumettre un job au cluster partagé avec les ressources autorisées."""
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"{RACINE}/{script}",
        application_args=["--date", "{{ ds }}"],
        pool=POOL,
        pool_slots=1,
        env_vars={
            "GROUPE": GROUPE,
            "PYTHONPATH": RACINE,
            "HADOOP_USER_NAME": GROUPE,
            **(variables or {}),
        },
        deploy_mode="client",
        num_executors=1,
        executor_cores=1,
        total_executor_cores=1,
        executor_memory="1g",
        driver_memory="512m",
        name=f"g3_{task_id}",
        verbose=False,
        do_xcom_push=False,
    )


# Le résultat MapReduce est dérivé des mêmes fichiers que la Bronze.
# On remplace seulement notre sortie de la date, après réussite du job.
# Chemins ABSOLUS pour mapper/reducer : le serveur exécute hadoop-streaming en mode
# LocalJobRunner (pas de YARN pour les groupes), où `-files` ne place pas les scripts dans
# le répertoire de travail du sous-processus ; « python3 mapper.py » (relatif) échouait alors
# avec « can't open file » (code 2). En local, $RACINE est visible depuis le sous-processus.
COMMANDE_MAPREDUCE = """
set -euo pipefail
[[ "$JOUR" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]
entree="/datalake/g3/bronze/pageviews/date=$JOUR/*.gz"
parent="/datalake/g3/mapreduce"
sortie="$parent/date=$JOUR"
temporaire="$parent/date=$JOUR.tmp"
hdfs dfs -mkdir -p "$parent"
if hdfs dfs -test -e "$temporaire"; then
    hdfs dfs -rm -r "$temporaire"
fi
hadoop jar "$HADOOP_STREAMING_JAR" \\
    -D mapreduce.job.reduces=1 \\
    -files "$RACINE/mapreduce/mapper.py,$RACINE/mapreduce/reducer.py" \\
    -input "$entree" -output "$temporaire" \\
    -mapper "python3 $RACINE/mapreduce/mapper.py" \\
    -combiner "python3 $RACINE/mapreduce/reducer.py" \\
    -reducer "python3 $RACINE/mapreduce/reducer.py"
if hdfs dfs -test -e "$sortie"; then
    hdfs dfs -rm -r "$sortie"
fi
hdfs dfs -mv "$temporaire" "$sortie"
"""


with DAG(
    dag_id="g3_batch_quotidien",
    description="Pipeline batch quotidien WikiPulse sur DataPulse",
    start_date=pendulum.datetime(2026, 11, 1, 3, tz="UTC"),
    end_date=pendulum.datetime(2026, 11, 14, 3, tz="UTC"),
    # Conserver {{ ds }} comme date du jour traité, même sous Airflow 3.
    schedule=CronDataIntervalTimetable("0 3 * * *", timezone="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "ashura-mane",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": alerte_echec,
    },
    tags=["g3", "wikipulse", "batch"],
) as dag:
    ingestion = BashOperator(
        task_id="ingestion_pageviews",
        bash_command='python -m ingestion.pageviews --date "$JOUR"',
        cwd=RACINE,
        env={"GROUPE": GROUPE, "HADOOP_USER_NAME": GROUPE, "JOUR": "{{ ds }}"},
        append_env=True,
        do_xcom_push=False,
    )

    bronze = tache_spark("chargement_bronze", "spark/batch/load_bronze_pageviews.py")
    silver = tache_spark("transformation_silver", "spark/batch/silver_pageviews.py")
    gold = tache_spark("transformation_gold", "spark/batch/silver_to_gold.py")
    qualite = tache_spark("controles_qualite", "spark/batch/controles_qualite.py")

    elasticsearch = tache_spark(
        "chargement_elasticsearch",
        "serving/load_gold.py",
        {"ES_PASSWORD": "{{ var.value.g3_es_password }}"},
    )

    mapreduce = BashOperator(
        task_id="comparaison_mapreduce",
        bash_command=COMMANDE_MAPREDUCE,
        cwd=RACINE,
        env={
            "GROUPE": GROUPE,
            "HADOOP_USER_NAME": GROUPE,
            "RACINE": RACINE,
            "JOUR": "{{ ds }}",
        },
        append_env=True,
        pool=POOL,
        pool_slots=1,
        do_xcom_push=False,
    )

    # Le serveur n'archive pas les événements bruts (#96). Silver recentchange
    # est alimentée par le streaming, pas par une réécriture à partir du brut.
    ingestion >> bronze >> silver >> gold >> qualite >> elasticsearch
    ingestion >> mapreduce
