from datetime import datetime

import pytest

from spark.streaming.streaming_job import modifications_par_minute, parser_evenements


@pytest.mark.spark
def test_modifications_par_minute(spark):
    # 3 modifications frwiki à 12:00, 1 à 12:01, 1 modification enwiki à 12:00
    lignes = [
        ("frwiki", datetime(2026, 12, 10, 12, 0, 5)),
        ("frwiki", datetime(2026, 12, 10, 12, 0, 20)),
        ("frwiki", datetime(2026, 12, 10, 12, 0, 50)),
        ("frwiki", datetime(2026, 12, 10, 12, 1, 10)),
        ("enwiki", datetime(2026, 12, 10, 12, 0, 10)),
    ]
    df = spark.createDataFrame(lignes, ["wiki", "event_time"])

    resultat = modifications_par_minute(df).collect()

    assert len(resultat) == 3  # frwiki 12:00, frwiki 12:01, enwiki 12:00
    assert sorted(r["nb_modifications"] for r in resultat) == [1, 1, 3]


@pytest.mark.spark
def test_parser_garde_seulement_edit_et_new(spark):
    messages = [
        ('{"type":"edit","title":"Paris","wiki":"frwiki","bot":false,"timestamp":1797116950}',),
        ('{"type":"new","title":"Dakar","wiki":"frwiki","bot":true,"timestamp":1797116951}',),
        ('{"type":"categorize","title":"Cat","wiki":"frwiki","bot":true,"timestamp":1797116952}',),
    ]
    brut = spark.createDataFrame(messages, ["value"])

    resultat = parser_evenements(brut).collect()

    assert sorted(r["title"] for r in resultat) == ["Dakar", "Paris"]
    assert all(r["event_time"] is not None for r in resultat)
