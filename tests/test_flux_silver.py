import json
from datetime import datetime

import pytest

from spark.streaming.flux_silver import (
    COLONNES_SILVER,
    RESSOURCES,
    nettoyer_evenements,
    requete_fusion,
    separer_valides,
)


def message(**champs):
    base = {
        "meta": {"id": "m1"},
        "wiki": "frwiki",
        "type": "edit",
        "namespace": 0,
        "title": "Paris",
        "bot": False,
        "timestamp": 1797116950,
        "user_hash": "abc123",
    }
    base.update(champs)
    return (json.dumps(base),)


def brut(spark, *messages):
    return spark.createDataFrame(list(messages), ["value"])


@pytest.mark.spark
def test_colonnes_et_types_de_silver(spark):
    resultat = nettoyer_evenements(brut(spark, message()))

    assert resultat.columns == COLONNES_SILVER
    ligne = resultat.collect()[0]
    assert ligne["ts"] == datetime(2026, 12, 12, 23, 9, 10)
    assert (ligne["meta_id"], ligne["user_hash"], ligne["title"]) == ("m1", "abc123", "Paris")


@pytest.mark.spark
def test_titre_garde_pour_les_articles_seulement(spark):
    resultat = nettoyer_evenements(
        brut(spark, message(), message(meta={"id": "m2"}, namespace=2, title="Utilisateur:Awa"))
    ).collect()

    titres = {r["meta_id"]: r["title"] for r in resultat}
    assert titres == {"m1": "Paris", "m2": None}


@pytest.mark.spark
def test_ecarte_les_wikis_non_suivis(spark):
    resultat = nettoyer_evenements(
        brut(spark, message(), message(meta={"id": "m2"}, wiki="commonswiki"))
    ).collect()

    assert [r["meta_id"] for r in resultat] == ["m1"]


@pytest.mark.spark
def test_n_a_aucune_colonne_user(spark):
    resultat = nettoyer_evenements(brut(spark, message(user="Awa")))

    assert "user" not in resultat.columns


@pytest.mark.spark
def test_separer_valides_ecarte_les_incomplets_et_les_doublons(spark):
    evenements = nettoyer_evenements(
        brut(
            spark,
            message(),
            message(),  # même meta.id : doublon
            message(meta={"id": "m2"}, timestamp=None),
            message(meta={"id": None}),
            message(meta={"id": "m3"}, type=None),
            ("pas du json",),
        )
    )

    resultat = separer_valides(evenements).collect()

    assert [r["meta_id"] for r in resultat] == ["m1"]


def test_requete_fusion_n_insere_que_les_nouveaux():
    requete = requete_fusion("vue", "lake.silver.recentchange", "2026-12-12 10:00:00", "2026-12-12 10:05:00")
    sql = " ".join(requete.split())

    assert "MERGE INTO lake.silver.recentchange t USING vue s" in sql
    assert "t.meta_id = s.meta_id" in sql
    assert "t.ts >= TIMESTAMP '2026-12-12 10:00:00'" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql
    assert "UPDATE" not in sql  # un doublon ne modifie jamais la ligne existante


def test_ressources_compatibles_avec_le_job_des_indicateurs():
    # le worker a 1 Go d'exécuteurs : deux jobs de 512 Mo et 1 cœur chacun y tiennent ensemble
    assert RESSOURCES == {"spark.cores.max": "1", "spark.executor.memory": "512m"}


@pytest.mark.spark
def test_creer_spark_applique_les_options_supplementaires():
    from common.spark import creer_spark

    session = creer_spark("essai", iceberg=False, master="local[1]", conf={"spark.wikipulse.essai": "ok"})

    assert session.conf.get("spark.wikipulse.essai") == "ok"
