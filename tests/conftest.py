"""Fixtures partagées des tests.

La fixture `spark` fournit une SparkSession locale, sans Iceberg ni cluster, partagée par toute
la session de tests (la démarrer coûte quelques secondes). Les fonctions de transformation
doivent donc prendre et rendre des DataFrames, sans lire ni écrire elles-mêmes les tables :
c'est ce qui les rend testables ici.
"""

import os

import pytest

# Avant toute SparkSession : les processus Python des exécuteurs héritent de cet environnement.
os.environ.setdefault("PSEUDO_SALT", "sel-de-test")


@pytest.fixture(scope="session")
def spark():
    from common.spark import creer_spark

    session = creer_spark("tests", iceberg=False, master="local[1]")
    session.conf.set("spark.sql.shuffle.partitions", "1")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
