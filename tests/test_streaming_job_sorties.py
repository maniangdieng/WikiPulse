"""Sorties du job streaming (#22, #23) : sélection des sorties, MERGE Iceberg, foreachBatch.

Le foreachBatch est appelé à la main sur un DataFrame statique : on vérifie les documents
envoyés à Elasticsearch (index, _id, champs autorisés par les mappings) sans cluster.
"""

import json
from datetime import datetime
from pathlib import Path

import pytest

from spark.streaming import streaming_job
from spark.streaming.streaming_job import (
    COLONNES_ICEBERG,
    completer_colonnes,
    croisement_ind4,
    croisement_ind5,
    croisement_ind6,
    ecrire_iceberg,
    fabriquer_ecriture,
    lire_sorties,
    modifications_derniere_heure,
    normaliser,
    requete_fusion_indicateurs,
)

JEUDI_12H = datetime(2026, 12, 10, 12, 0)


def test_lire_sorties():
    assert lire_sorties("console") == ("console",)
    assert lire_sorties("elasticsearch, iceberg") == ("elasticsearch", "iceberg")
    assert lire_sorties("iceberg,iceberg") == ("iceberg",)


@pytest.mark.parametrize("valeur", ["", " , ", "kafka", "elasticsearch,mongodb"])
def test_lire_sorties_refuse_une_valeur_inconnue(valeur):
    with pytest.raises(ValueError, match="STREAMING_SORTIE"):
        lire_sorties(valeur)


def test_fusion_compare_les_titres_nuls_et_borne_les_partitions():
    sql = requete_fusion_indicateurs(
        "lot", "lake.gold.indicateurs_temps_reel", "2026-12-10 12:00:00", "2026-12-10 12:05:00", "ind4"
    )

    assert "t.indicateur = 'ind4'" in sql  # filtre fixe : deux requêtes en parallèle ne se bloquent pas
    assert "t.titre <=> s.titre" in sql
    assert "t.fenetre_debut >= TIMESTAMP '2026-12-10 12:00:00'" in sql
    assert "WHEN MATCHED THEN UPDATE SET *" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql


def test_colonnes_iceberg_identiques_au_ddl():
    ddl = (Path(__file__).parent.parent / "sql" / "gold_indicateurs.sql").read_text(encoding="utf-8")
    table = ddl.split("CREATE TABLE IF NOT EXISTS lake.gold.indicateurs_temps_reel (")[1].split(") USING")[0]
    colonnes_ddl = [
        ligne.split()[0]
        for ligne in table.splitlines()
        if ligne.strip() and not ligne.strip().startswith("--")
    ]

    assert colonnes_ddl == list(COLONNES_ICEBERG)


def test_les_champs_de_chaque_indicateur_existent_dans_les_mappings():
    racine = Path(__file__).parent.parent / "serving" / "templates"
    champs = {
        famille: set(
            json.loads((racine / f"{famille}.json").read_text())["template"]["mappings"]["properties"]
        )
        for famille in ("temps-reel", "croise")
    }

    # Tout ce que Iceberg sait stocker doit pouvoir aller dans Elasticsearch (mapping « strict »).
    assert set(COLONNES_ICEBERG) <= champs["temps-reel"] | champs["croise"]


@pytest.mark.spark
def test_ecrire_iceberg_fige_le_lot_puis_tente_le_merge(spark):
    """Sans Iceberg dans la session de test, le MERGE échoue sur la table absente : preuve que le lot
    a été complété, figé (localCheckpoint) et exposé en vue avant la requête."""
    from pyspark.errors import AnalysisException  # noqa: PLC0415
    from pyspark.sql import functions as F  # noqa: PLC0415, N812

    base = spark.createDataFrame(
        [("frwiki", JEUDI_12H, JEUDI_12H, 3)],
        "wiki string, fenetre_debut timestamp, fenetre_fin timestamp, nb_modifications bigint",
    ).withColumn("indicateur", F.lit("ind1"))

    with pytest.raises(AnalysisException):
        ecrire_iceberg(base, "table_inexistante", "lot_essai", "ind1")

    assert spark.table("lot_essai").columns == list(COLONNES_ICEBERG)
    spark.catalog.dropTempView("lot_essai")


@pytest.mark.spark
def test_completer_colonnes_ajoute_les_colonnes_manquantes_avec_leur_type(spark):
    ind1 = spark.createDataFrame(
        [("frwiki", JEUDI_12H, JEUDI_12H, 3)],
        "wiki string, fenetre_debut timestamp, fenetre_fin timestamp, nb_modifications bigint",
    ).withColumn("indicateur", __import__("pyspark.sql.functions", fromlist=["lit"]).lit("ind1"))

    complet = completer_colonnes(ind1)

    assert complet.columns == list(COLONNES_ICEBERG)
    assert dict(complet.dtypes) == {nom: type_sql for nom, type_sql in COLONNES_ICEBERG.items()}
    assert complet.collect()[0]["ecart_pct"] is None


@pytest.mark.spark
def test_normaliser_renomme_et_ajoute_les_dates(spark):
    df = spark.createDataFrame(
        [("frwiki", "Paris", 0, JEUDI_12H)], "wiki string, title string, namespace int, event_time timestamp"
    )
    pages = streaming_job.modifications_par_page(df)

    ligne = normaliser(pages, "ind3").collect()[0].asDict()

    assert ligne["titre"] == "Paris"
    assert ligne["indicateur"] == "ind3"
    assert "window" not in ligne
    assert ligne["fenetre_fin"] > ligne["fenetre_debut"]


@pytest.mark.spark
def test_ind6_base_ne_garde_que_les_wikis_suivis(spark):
    df = spark.createDataFrame(
        [("frwiki", JEUDI_12H), ("commonswiki", JEUDI_12H)], "wiki string, event_time timestamp"
    )

    base = modifications_derniere_heure(df)

    assert {r["wiki"] for r in base.collect()} == {"frwiki"}
    assert base.count() == 60  # une fenêtre d'une heure par minute de départ


# --- foreachBatch de bout en bout (sortie Elasticsearch simulée) --------------------------------


class _ConfigDeTest:
    """Les tables de référence sont des vues temporaires : table(zone, nom) renvoie le nom de la vue."""

    elasticsearch_url = "http://es.test"

    def table(self, zone, nom):
        return nom


@pytest.fixture(autouse=True)
def _sans_references(request):
    """La session Spark est partagée : on retire les vues de référence après chaque test."""
    yield
    if "spark" in request.fixturenames:
        spark = request.getfixturevalue("spark")
        for vue in ("ref_modifs_horaires", "ref_vues_pages", "ref_vues_horaires"):
            spark.catalog.dropTempView(vue)


@pytest.fixture
def es_simule(monkeypatch):
    envoyes = []
    monkeypatch.setattr(streaming_job, "creer_client", lambda url: object())
    monkeypatch.setattr(
        streaming_job, "envoyer", lambda client, actions: envoyes.extend(actions) or len(actions)
    )
    return envoyes


def _mappings():
    racine = Path(__file__).parent.parent / "serving" / "templates"
    return {
        famille: set(
            json.loads((racine / f"{famille}.json").read_text())["template"]["mappings"]["properties"]
        )
        for famille in ("temps-reel", "croise")
    }


@pytest.mark.spark
def test_lot_ind1_publie_ind1_et_ind4(spark, es_simule):
    cfg = _ConfigDeTest()
    spark.createDataFrame(
        [("frwiki", 4, 12, 3, 20.0, 21, 10.0)],
        "wiki string, jour_semaine int, heure int, nb_jours_jour_semaine int, moyenne_jour_semaine double,"
        " nb_jours_total int, moyenne_toutes_journees double",
    ).createOrReplaceTempView("ref_modifs_horaires")
    evenements = spark.createDataFrame(
        [("frwiki", JEUDI_12H.replace(second=5)) for _ in range(30)], "wiki string, event_time timestamp"
    )
    lot = streaming_job.modifications_par_minute(evenements)
    cles = ("indicateur", "fenetre_debut", "wiki")

    ecrire = fabriquer_ecriture("ind1", cles, cfg, ("elasticsearch",), [("ind4", croisement_ind4(cfg), cles)])
    ecrire(lot, 1)

    par_indicateur = {a["_source"]["indicateur"]: a for a in es_simule}
    assert set(par_indicateur) == {"ind1", "ind4"}
    assert par_indicateur["ind1"]["_index"] == "wikipulse-temps-reel-2026.12.10"
    assert par_indicateur["ind4"]["_index"] == "wikipulse-croise-2026.12.10"
    assert par_indicateur["ind4"]["_source"]["ecart_pct"] == 50.0
    assert par_indicateur["ind4"]["_source"]["reference"] == "jour_semaine"
    assert par_indicateur["ind1"]["_id"] != par_indicateur["ind4"]["_id"]  # indicateur dans la clé


@pytest.mark.spark
def test_lot_ind3_publie_ind3_et_ind5(spark, es_simule):
    cfg = _ConfigDeTest()
    spark.createDataFrame(
        [("frwiki", "Jean_Dupont", 5000.0, 14)],
        "wiki string, titre string, vues_moyennes_jour double, nb_jours int",
    ).createOrReplaceTempView("ref_vues_pages")
    evenements = spark.createDataFrame(
        [("frwiki", "Jean Dupont", 0, JEUDI_12H.replace(second=5)) for _ in range(4)],
        "wiki string, title string, namespace int, event_time timestamp",
    )
    lot = streaming_job.modifications_par_page(evenements)
    cles_page = ("indicateur", "fenetre_debut", "wiki", "titre")

    fabriquer_ecriture(
        "ind3", cles_page, cfg, ("elasticsearch",), [("ind5", croisement_ind5(cfg), cles_page)]
    )(lot, 1)

    ind5 = [a["_source"] for a in es_simule if a["_source"]["indicateur"] == "ind5"]
    assert len(ind5) == 15  # une ligne par fenêtre glissante qui contient les modifications
    assert {d["titre"] for d in ind5} == {"Jean Dupont"}
    assert {d["vues_moyennes_jour"] for d in ind5} == {5000.0}
    assert len([a for a in es_simule if a["_source"]["indicateur"] == "ind3"]) == 15


@pytest.mark.spark
def test_lot_ind6_ne_publie_que_le_croisement(spark, es_simule):
    cfg = _ConfigDeTest()
    spark.createDataFrame(
        [("frwiki", h, 14, 1_000_000.0) for h in range(24)],
        "wiki string, heure int, nb_jours int, vues_moyennes_heure double",
    ).createOrReplaceTempView("ref_vues_horaires")
    evenements = spark.createDataFrame(
        [("frwiki", JEUDI_12H.replace(second=5)) for _ in range(10)], "wiki string, event_time timestamp"
    )
    cles = ("indicateur", "fenetre_debut", "wiki")

    fabriquer_ecriture(
        "ind6", cles, cfg, ("elasticsearch",), [("ind6", croisement_ind6(cfg), cles)], publier_base=False
    )(modifications_derniere_heure(evenements), 1)

    assert {a["_source"]["indicateur"] for a in es_simule} == {"ind6"}
    assert all(a["_index"].startswith("wikipulse-croise-") for a in es_simule)
    assert {a["_source"]["modifs_pour_100k_vues"] for a in es_simule} == {1.0}  # 10 / 1 000 000 x 100 000


@pytest.mark.spark
def test_croisement_en_echec_ne_coupe_pas_l_indicateur_de_base(spark, es_simule):
    cfg = _ConfigDeTest()  # aucune vue de référence : la lecture de la table échoue
    evenements = spark.createDataFrame(
        [("frwiki", JEUDI_12H.replace(second=5))], "wiki string, event_time timestamp"
    )
    cles = ("indicateur", "fenetre_debut", "wiki")

    fabriquer_ecriture("ind1", cles, cfg, ("elasticsearch",), [("ind4", croisement_ind4(cfg), cles)])(
        streaming_job.modifications_par_minute(evenements), 1
    )

    assert {a["_source"]["indicateur"] for a in es_simule} == {"ind1"}


@pytest.mark.spark
def test_documents_elasticsearch_respectent_les_mappings(spark, es_simule):
    cfg = _ConfigDeTest()
    spark.createDataFrame(
        [("frwiki", 4, 12, 3, 20.0, 21, 10.0)],
        "wiki string, jour_semaine int, heure int, nb_jours_jour_semaine int, moyenne_jour_semaine double,"
        " nb_jours_total int, moyenne_toutes_journees double",
    ).createOrReplaceTempView("ref_modifs_horaires")
    evenements = spark.createDataFrame(
        [("frwiki", JEUDI_12H.replace(second=5))], "wiki string, event_time timestamp"
    )
    cles = ("indicateur", "fenetre_debut", "wiki")

    fabriquer_ecriture("ind1", cles, cfg, ("elasticsearch",), [("ind4", croisement_ind4(cfg), cles)])(
        streaming_job.modifications_par_minute(evenements), 1
    )

    mappings = _mappings()
    for action in es_simule:
        famille = "temps-reel" if "temps-reel" in action["_index"] else "croise"
        assert set(action["_source"]) <= mappings[famille], (
            action["_index"],
            set(action["_source"]) - mappings[famille],
        )
