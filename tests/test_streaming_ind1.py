from datetime import datetime

from spark.streaming.streaming_job import modifications_par_minute


def test_modifications_par_minute(spark):  # "spark" vient de tests/conftest.py
    # 3 modifications frwiki à 12:00, 1 modification frwiki à 12:01
    lignes = [
        ("frwiki", datetime(2026, 12, 10, 12, 0, 5)),
        ("frwiki", datetime(2026, 12, 10, 12, 0, 20)),
        ("frwiki", datetime(2026, 12, 10, 12, 0, 50)),
        ("frwiki", datetime(2026, 12, 10, 12, 1, 10)),
    ]
    df = spark.createDataFrame(lignes, ["wiki", "event_time"])

    resultat = modifications_par_minute(df).collect()

    assert len(resultat) == 2  # deux minutes
    assert sorted(r["nb_modifications"] for r in resultat) == [1, 3]
