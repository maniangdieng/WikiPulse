from datetime import datetime

import pytest

from spark.streaming.streaming_job import modifications_par_page, part_bots_humains

T0 = datetime(2026, 12, 10, 12, 0, 5)


@pytest.mark.spark
def test_part_bots_humains(spark):
    # un robot, un humain, un événement sans champ bot (compté comme humain)
    df = spark.createDataFrame(
        [("frwiki", True, T0), ("frwiki", False, T0), ("frwiki", None, T0)],
        "wiki string, bot boolean, event_time timestamp",
    )

    ligne = part_bots_humains(df).collect()[0]

    assert ligne["nb_total"] == 3
    assert ligne["nb_bots"] == 1
    assert ligne["nb_humains"] == 2
    assert ligne["part_bots"] == pytest.approx(0.3333, abs=0.001)


@pytest.mark.spark
def test_une_modification_apparait_dans_15_fenetres(spark):
    df = spark.createDataFrame(
        [("frwiki", "Paris", 0, T0)],
        "wiki string, title string, namespace int, event_time timestamp",
    )

    assert modifications_par_page(df).count() == 15


@pytest.mark.spark
def test_pages_hors_articles_ou_hors_wikis_suivis_ignorees(spark):
    df = spark.createDataFrame(
        [
            ("frwiki", "Discussion:Paris", 1, T0),  # pas un article
            ("commonswiki", "File:Photo.jpg", 0, T0),  # wiki non suivi
        ],
        "wiki string, title string, namespace int, event_time timestamp",
    )

    assert modifications_par_page(df).count() == 0
