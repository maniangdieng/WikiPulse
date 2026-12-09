"""Tests du paquet common (socle). Servent aussi d'exemples de tests pour l'équipe."""

from datetime import date

import pytest

from common.config import WIKIS_SUIVIS, charger_config, sel_pseudonymisation, wiki_depuis_code_pageviews
from common.spark import options_iceberg, telecharger_jars


def test_chemin_bronze_partitionne_par_date(monkeypatch):
    monkeypatch.delenv("DATALAKE_ROOT", raising=False)
    cfg = charger_config()
    assert cfg.chemin_bronze("pageviews", date(2026, 11, 3)) == "/datalake/bronze/pageviews/date=2026-11-03"


def test_chemin_bronze_refuse_une_date_invalide():
    with pytest.raises(ValueError):
        charger_config().chemin_bronze("pageviews", "2026-13-40")


def test_nom_de_table_complet():
    assert charger_config().table("silver", "pageviews") == "lake.silver.pageviews"


def test_zone_inconnue_refusee():
    with pytest.raises(ValueError):
        charger_config().table("platine", "x")


def test_config_surchargee_par_l_environnement(monkeypatch):
    monkeypatch.setenv("ICEBERG_CATALOG", "essai")
    assert charger_config().table("gold", "dim_temps") == "essai.gold.dim_temps"


def test_sept_wikis_suivis():
    assert len(WIKIS_SUIVIS) == 7 and "wowiki" in WIKIS_SUIVIS


@pytest.mark.parametrize("valeur", ["", "changeme"])
def test_sel_absent_ou_factice_refuse(monkeypatch, valeur):
    monkeypatch.setenv("PSEUDO_SALT", valeur)
    with pytest.raises(RuntimeError):
        sel_pseudonymisation()


def test_options_iceberg_catalogue_rest():
    opts = options_iceberg(charger_config())
    assert opts["spark.sql.catalog.lake.type"] == "rest"
    assert opts["spark.sql.session.timeZone"] == "UTC"


@pytest.mark.parametrize(
    ("code", "attendu"),
    [("fr", "frwiki"), ("fr.m", "frwiki"), ("WO", "wowiki"), ("fr.b", None), ("fr.m.d", None), ("", None)],
)
def test_wiki_depuis_code_pageviews(code, attendu):
    assert wiki_depuis_code_pageviews(code) == attendu


def test_entrepot_iceberg_derive_de_hdfs(monkeypatch):
    monkeypatch.delenv("ICEBERG_WAREHOUSE", raising=False)
    monkeypatch.setenv("HDFS_URL", "hdfs://autre:9000/")
    assert charger_config().iceberg_warehouse == "hdfs://autre:9000/datalake/warehouse"


@pytest.mark.parametrize(("valeur", "attendu"), [("", False), ("0", False), ("1", True), ("true", True)])
def test_telechargement_jars_sur_demande(monkeypatch, valeur, attendu):
    monkeypatch.setenv("SPARK_TELECHARGER_JARS", valeur)
    assert telecharger_jars() is attendu


@pytest.mark.spark
def test_spark_locale_demarre(spark):
    df = spark.createDataFrame([("frwiki", 3), ("enwiki", 5)], ["wiki", "vues"])
    assert df.groupBy().sum("vues").collect()[0][0] == 8
