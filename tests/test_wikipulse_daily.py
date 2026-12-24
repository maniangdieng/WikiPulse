"""Contrats des DAG DataPulse (#97), sans installer Airflow dans la CI."""

import importlib.util
import sys
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

DOSSIER_DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"


class FauxDAG:
    def __init__(self, **options):
        self.options = options

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class FauxOperateur:
    def __init__(self, **options):
        self.options = options
        self.suivantes = []

    def __rshift__(self, autre):
        self.suivantes.append(autre)
        return autre


class FauxHoraire:
    def __init__(self, cron, timezone):
        self.cron = cron
        self.timezone = timezone


@pytest.fixture
def charger_dag(monkeypatch):
    """Vérifier les options et les dépendances sans cluster ni secrets."""
    modules = {
        "pendulum": SimpleNamespace(datetime=lambda *a, tz: datetime(*a, tzinfo=UTC)),
        "airflow": SimpleNamespace(),
        "airflow.sdk": SimpleNamespace(DAG=FauxDAG),
        "airflow.providers": SimpleNamespace(),
        "airflow.providers.standard": SimpleNamespace(),
        "airflow.providers.standard.operators": SimpleNamespace(),
        "airflow.providers.standard.operators.bash": SimpleNamespace(BashOperator=FauxOperateur),
        "airflow.providers.apache": SimpleNamespace(),
        "airflow.providers.apache.spark": SimpleNamespace(),
        "airflow.providers.apache.spark.operators": SimpleNamespace(),
        "airflow.providers.apache.spark.operators.spark_submit": SimpleNamespace(
            SparkSubmitOperator=FauxOperateur,
        ),
        "airflow.timetables": SimpleNamespace(),
        "airflow.timetables.interval": SimpleNamespace(CronDataIntervalTimetable=FauxHoraire),
    }

    for nom, module in modules.items():
        monkeypatch.setitem(sys.modules, nom, module)

    def charger(nom):
        spec = importlib.util.spec_from_file_location(f"{nom}_test", DOSSIER_DAGS / f"{nom}.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    return charger


@pytest.fixture
def dag_module(charger_dag):
    return charger_dag("wikipulse_daily")


def test_identite_et_planification_du_batch(dag_module):
    options = dag_module.dag.options
    assert options["dag_id"] == "g3_batch_quotidien"
    assert "g3" in options["tags"]
    assert options["schedule"].cron == "0 3 * * *"
    assert options["schedule"].timezone == "UTC"
    assert options["start_date"] == datetime(2026, 11, 1, 3, tzinfo=UTC)
    assert options["end_date"] == datetime(2026, 11, 14, 3, tzinfo=UTC)
    assert options["catchup"] is True
    assert options["max_active_runs"] == 1


@pytest.mark.parametrize(
    ("attribut", "script"),
    [
        ("bronze", "spark/batch/load_bronze_pageviews.py"),
        ("silver", "spark/batch/silver_pageviews.py"),
        ("gold", "spark/batch/silver_to_gold.py"),
        ("qualite", "spark/batch/controles_qualite.py"),
        ("elasticsearch", "serving/load_gold.py"),
    ],
)
def test_soumissions_spark(dag_module, attribut, script):
    options = getattr(dag_module, attribut).options
    assert options["application"] == f"/opt/datapulse/groupes/g3/{script}"
    assert options["application_args"] == ["--date", "{{ ds }}"]
    assert options["pool"] == "spark"
    assert options["pool_slots"] == 1
    assert options["env_vars"]["GROUPE"] == "g3"
    assert options["deploy_mode"] == "client"
    assert options["num_executors"] == options["executor_cores"] == options["total_executor_cores"] == 1
    assert options["executor_memory"] == "1g"
    assert options["driver_memory"] == "512m"
    assert options["do_xcom_push"] is False


def test_chaine_du_batch(dag_module):
    m = dag_module
    assert m.ingestion.suivantes == [m.bronze, m.mapreduce]
    assert m.bronze.suivantes == [m.silver]
    assert m.silver.suivantes == [m.gold]
    assert m.gold.suivantes == [m.qualite]
    assert m.qualite.suivantes == [m.elasticsearch]


def test_ingestion_webhdfs(dag_module):
    options = dag_module.ingestion.options
    assert options["cwd"] == "/opt/datapulse/groupes/g3"
    assert options["env"]["GROUPE"] == "g3"
    assert options["env"]["JOUR"] == "{{ ds }}"
    assert options["append_env"] is True
    assert "ingestion.pageviews" in options["bash_command"]


def test_mapreduce_limite_au_groupe(dag_module):
    options = dag_module.mapreduce.options
    commande = options["bash_command"]
    assert options["pool"] == "spark"
    assert options["pool_slots"] == 1
    assert options["env"]["GROUPE"] == "g3"
    assert options["env"]["JOUR"] == "{{ ds }}"
    assert options["append_env"] is True
    assert 'hadoop jar "$HADOOP_STREAMING_JAR"' in commande
    assert "/datalake/g3/bronze/pageviews/" in commande
    assert "/datalake/g3/mapreduce" in commande
    assert "mapper.py" in commande and "reducer.py" in commande
    assert commande.index("hadoop jar") < commande.index('hdfs dfs -rm -r "$sortie"')
    assert "docker" not in commande


def test_es_charge_le_secret_par_gabarit(dag_module):
    assert dag_module.elasticsearch.options["env_vars"]["ES_PASSWORD"] == "{{ var.value.g3_es_password }}"
    assert "HASH_SALT" not in dag_module.silver.options["env_vars"]


def test_fraicheur_streaming(charger_dag):
    m = charger_dag("wikipulse_streaming_health")
    options = m.dag.options
    tache = m.surveillance.options
    assert options["dag_id"] == "g3_fraicheur_streaming"
    assert options["schedule"] == "*/2 * * * *"
    assert options["catchup"] is False
    assert "g3" in options["tags"]
    assert tache["env"]["GROUPE"] == "g3"
    assert tache["env"]["ES_PASSWORD"] == "{{ var.value.g3_es_password }}"
    assert tache["append_env"] is True
    assert tache["do_xcom_push"] is False
    assert "controler_streaming" in tache["bash_command"]


def test_demo_airflow3(charger_dag):
    module = charger_dag("hello_wikipulse")
    assert module.dag.options["dag_id"] == "g3_hello_wikipulse"
    assert "g3" in module.dag.options["tags"]
    assert module.dag.options["schedule"] is None


@pytest.mark.parametrize("nom", ["wikipulse_daily", "wikipulse_streaming_health"])
def test_callback_ne_journalise_pas_le_contenu_de_exception(charger_dag, caplog, nom):
    module = charger_dag(nom)
    module.alerte_echec({
        "task_instance": SimpleNamespace(dag_id="g3_test", task_id="test", run_id="test"),
        "exception": RuntimeError("valeur-confidentielle-factice"),
    })
    assert "ALERTE WikiPulse" in caplog.text
    assert "valeur-confidentielle-factice" not in caplog.text
