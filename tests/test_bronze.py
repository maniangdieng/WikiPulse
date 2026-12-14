"""Tests du chargement bronze (#12)."""

from datetime import date

import pytest

from spark.batch.bronze import ajouter_ts

PAGEVIEWS = r"pageviews-(\d{8}-\d{2})0000\.gz$"
FLUX = r"heure=(\d{2})\.jsonl\.gz$"


@pytest.mark.parametrize(
    ("fichier", "motif", "fin_de_periode", "attendu"),
    [
        ("pageviews-20261103-070000.gz", PAGEVIEWS, True, "2026-11-03 06:00:00"),
        ("pageviews-20261104-000000.gz", PAGEVIEWS, True, "2026-11-03 23:00:00"),
        ("heure=07.jsonl.gz", FLUX, False, "2026-11-03 07:00:00"),
    ],
)
def test_ts_est_le_debut_de_l_heure_couverte(spark, fichier, motif, fin_de_periode, attendu):
    chemin = f"hdfs://x/date=2026-11-03/{fichier}"
    df = spark.createDataFrame([("brut", chemin)], "ligne string, chemin string")
    resultat = ajouter_ts(df, date(2026, 11, 3), motif, fin_de_periode)
    lignes = resultat.selectExpr("ligne", "cast(ts as string)").collect()
    assert [tuple(r) for r in lignes] == [("brut", attendu)]


def test_fichier_pageviews_d_un_autre_jour_refuse(spark):
    df = spark.createDataFrame(
        [("brut", "hdfs://x/pageviews-20261103-000000.gz")], "ligne string, chemin string"
    )
    with pytest.raises(Exception, match="hors du 2026-11-03"):
        ajouter_ts(df, date(2026, 11, 3), PAGEVIEWS, fin_de_periode=True).collect()


def test_nom_de_fichier_sans_heure_refuse(spark):
    df = spark.createDataFrame([("brut", "hdfs://x/autre.gz")], "ligne string, chemin string")
    with pytest.raises(Exception, match="CANNOT_PARSE_TIMESTAMP"):
        ajouter_ts(df, date(2026, 11, 3), r"heure=(\d{2})").collect()
