"""Fixtures partagées des tests.

La fixture `spark` fournit une SparkSession locale, sans Iceberg ni cluster, partagée par toute
la session de tests (la démarrer coûte quelques secondes). Les fonctions de transformation
doivent donc prendre et rendre des DataFrames, sans lire ni écrire elles-mêmes les tables :
c'est ce qui les rend testables ici.
"""

import importlib.util
import os

import pytest

# Avant toute SparkSession : les processus Python des exécuteurs héritent de cet environnement.
os.environ.setdefault("PSEUDO_SALT", "sel-de-test")

_TESTS_SPARK = {
    "test_bronze.py",
    "test_silver_pageviews.py",
    "test_silver_recentchange.py",
    "test_streaming_ind1.py",
    "test_streaming_ind2_ind3.py",
}


def _pyspark_absent():
    return importlib.util.find_spec("pyspark") is None


def pytest_ignore_collect(collection_path, config):
    """Ignore les fichiers de test Spark si pyspark n'est pas installé."""
    if _pyspark_absent() and collection_path.name in _TESTS_SPARK:
        return True
    return None


def pytest_collection_modifyitems(config, items):
    """Skip les tests marqués 'spark' si pyspark n'est pas installé."""
    if not _pyspark_absent():
        return
    skip = pytest.mark.skip(reason="pyspark non installé")
    for item in items:
        if "spark" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def spark():
    from common.spark import creer_spark

    session = creer_spark("tests", iceberg=False, master="local[1]")
    session.conf.set("spark.sql.shuffle.partitions", "1")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
