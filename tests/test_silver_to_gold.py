"""Tests du passage silver → gold des pageviews (#17)."""

from datetime import date, datetime

import pytest
from pyspark.sql import functions as F

from spark.batch.silver_to_gold import (
    dim_acces,
    dim_page,
    dim_temps,
    dim_wiki,
    fait_consultation,
    top_pages,
)

pytestmark = pytest.mark.spark
H = datetime(2026, 11, 7, 6)  # un samedi


def _silver(spark):
    lignes = [
        (H, "frwiki", "desktop", "Dakar", 12, 100),
        (H, "frwiki", "mobile-web", "Dakar", 3, 30),
        (H, "enwiki", "desktop", "Dakar", 5, 50),
    ]
    schema = (
        "ts timestamp, wiki string, acces string, page_title string, "
        "count_views bigint, total_response_size bigint"
    )
    return spark.createDataFrame(lignes, schema)


def test_dimensions_fixes(spark):
    assert dim_wiki(spark).count() == 7
    assert sorted(r.acces for r in dim_acces(spark).collect()) == ["desktop", "mobile-web"]


def test_dim_temps_24_heures_et_weekend(spark):
    r = dim_temps(spark, date(2026, 11, 7)).collect()
    assert len(r) == 24
    assert {(x.jour_semaine, x.est_weekend) for x in r} == {(6, True)}


def test_dim_page_distingue_les_wikis(spark):
    pages = dim_page(_silver(spark))
    assert pages.count() == 2  # (frwiki, Dakar) et (enwiki, Dakar)
    assert pages.select("id_page").distinct().count() == 2


def test_fait_sans_perte_et_cles_coherentes(spark):
    silver = _silver(spark)
    fait = fait_consultation(silver)
    assert fait.count() == 3
    assert fait.agg({"count_views": "sum"}).first()[0] == 20
    # Chaque clé du fait existe dans sa dimension.
    pages = {r.id_page for r in dim_page(silver).collect()}
    wikis = {r.id_wiki for r in dim_wiki(spark).collect()}
    assert {r.id_page for r in fait.collect()} <= pages
    assert {r.id_wiki for r in fait.collect()} <= wikis


def test_top_pages_additionne_les_acces_et_departage_par_titre(spark):
    lignes = [
        (H, "frwiki", "desktop", "Zebre", 4, 1),
        (H, "frwiki", "desktop", "Dakar", 3, 1),
        (H, "frwiki", "mobile-web", "Dakar", 3, 1),
        (H, "frwiki", "desktop", "Abeille", 4, 1),
        (H, "enwiki", "desktop", "Dakar", 1, 1),
    ]
    silver = spark.createDataFrame(lignes, _silver(spark).schema)
    top = top_pages(silver, n=2).orderBy("wiki", F.desc("vues"), "titre").collect()
    assert [(r.wiki, r.titre, r.vues) for r in top] == [
        ("enwiki", "Dakar", 1),
        ("frwiki", "Dakar", 6),
        ("frwiki", "Abeille", 4),  # à égalité avec Zebre : départage par titre
    ]
