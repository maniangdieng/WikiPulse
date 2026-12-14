"""Tests du passage bronze → silver des pageviews (#15)."""

from datetime import datetime

import pytest

from spark.batch.silver_pageviews import classer

pytestmark = pytest.mark.spark
H = datetime(2026, 11, 3, 6)


def _classer(spark, *lignes):
    df = spark.createDataFrame([(ligne, H) for ligne in lignes], "ligne string, ts timestamp")
    return {r.ligne: r for r in classer(df).collect()}


def test_colonnes_typees_et_acces(spark):
    r = _classer(spark, "fr Dakar 12 0", "wo.m Dakar 3 0")
    bureau, mobile = r["fr Dakar 12 0"], r["wo.m Dakar 3 0"]
    obtenu = (bureau.wiki, bureau.acces, bureau.page_title, bureau.count_views)
    assert obtenu == ("frwiki", "desktop", "Dakar", 12)
    assert (mobile.wiki, mobile.acces, mobile.motif_rejet) == ("wowiki", "mobile-web", None)


def test_wikis_non_suivis_filtres(spark):
    r = _classer(spark, "fr.b Dakar 1 0", "it Roma 1 0", "fr.m.d Dakar 1 0", '"" x 1 0', "")
    assert [x.suivi for x in r.values()] == [False] * 5


@pytest.mark.parametrize(
    ("ligne", "motif"),
    [
        ("fr Dakar 12", "nombre_de_champs"),
        ("fr Grand Dakar 1 0", "nombre_de_champs"),
        ("fr  1 0", "titre_vide"),
        ("fr Dakar abc 0", "nombre_invalide"),
        ("fr Dakar 1 -5", "nombre_invalide"),
    ],
)
def test_rejets(spark, ligne, motif):
    r = _classer(spark, ligne)[ligne]
    assert (r.suivi, r.motif_rejet) == (True, motif)


def test_doublon_garde_une_seule_ligne(spark):
    df = spark.createDataFrame([("fr Dakar 1 0", H), ("fr Dakar 2 0", H)], "ligne string, ts timestamp")
    assert sorted((r.ligne, r.motif_rejet) for r in classer(df).collect()) == [
        ("fr Dakar 1 0", None),
        ("fr Dakar 2 0", "doublon"),
    ]
