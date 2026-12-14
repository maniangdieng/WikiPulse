"""Tests du chargement bronze (#12)."""

from datetime import date

import pytest

from spark.batch.bronze import ajouter_ts


@pytest.mark.parametrize(
    ("chemin", "motif"),
    [
        ("hdfs://x/date=2026-11-03/pageviews-20261103-070000.gz", r"pageviews-\d{8}-(\d{2})0000\.gz$"),
        ("hdfs://x/date=2026-11-03/heure=07.jsonl.gz", r"heure=(\d{2})\.jsonl\.gz$"),
    ],
)
def test_ts_vient_de_la_date_demandee_et_du_nom_de_fichier(spark, chemin, motif):
    df = spark.createDataFrame([("brut", chemin)], "ligne string, chemin string")
    resultat = ajouter_ts(df, date(2026, 11, 3), motif).selectExpr("ligne", "cast(ts as string) as ts")
    assert [tuple(r) for r in resultat.collect()] == [("brut", "2026-11-03 07:00:00")]


def test_nom_de_fichier_sans_heure_refuse(spark):
    df = spark.createDataFrame([("brut", "hdfs://x/autre.gz")], "ligne string, chemin string")
    with pytest.raises(Exception, match="CANNOT_PARSE_TIMESTAMP"):
        ajouter_ts(df, date(2026, 11, 3), r"heure=(\d{2})").collect()
