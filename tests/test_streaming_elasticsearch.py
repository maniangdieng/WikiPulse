import re
from datetime import datetime

import pytest

from spark.streaming.streaming_job import (
    modifications_par_minute,
    modifications_par_page,
    preparer_pour_elasticsearch,
)

FORMAT_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


@pytest.mark.spark
def test_ind1_a_les_colonnes_du_mapping(spark):
    df = spark.createDataFrame([("frwiki", datetime(2026, 12, 10, 12, 0, 5))], ["wiki", "event_time"])

    ligne = preparer_pour_elasticsearch(modifications_par_minute(df), "ind1").collect()[0].asDict()

    assert set(ligne) == {"wiki", "nb_modifications", "indicateur", "fenetre_debut", "fenetre_fin"}
    assert ligne["indicateur"] == "ind1"
    assert FORMAT_DATE.match(ligne["fenetre_debut"])
    assert ligne["fenetre_fin"] > ligne["fenetre_debut"]


@pytest.mark.spark
def test_ind3_title_devient_titre(spark):
    df = spark.createDataFrame(
        [("frwiki", "Paris", 0, datetime(2026, 12, 10, 12, 0, 5))],
        "wiki string, title string, namespace int, event_time timestamp",
    )

    ligne = preparer_pour_elasticsearch(modifications_par_page(df), "ind3").collect()[0].asDict()

    assert ligne["titre"] == "Paris"
    assert "title" not in ligne
