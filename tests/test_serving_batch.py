"""Restitution Elasticsearch des indicateurs batch et rétention (#24)."""

import json
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from serving.load_gold import (
    TOP,
    construire_documents,
    indicateur7,
    indicateur8,
    indicateur9,
    vues_du_jour,
)
from serving.mesurer_requetes import BATCH, CROISE, REQUETES, TEMPS_REEL, champs_utilises
from serving.purger_index import RETENTION_JOURS, index_a_supprimer

TEMPLATES = Path(__file__).parent.parent / "serving" / "templates"
JOUR = date(2026, 11, 3)


def _proprietes(famille):
    return set(json.loads((TEMPLATES / f"{famille}.json").read_text())["template"]["mappings"]["properties"])


# --- Documents -----------------------------------------------------------------------------------


def _lignes():
    l7 = [{"wiki": "frwiki", "titre": "Dakar", "vues": 900, "rang": 1}]
    l8 = [{"wiki": "frwiki", "acces": "desktop", "vues": 600, "part_vues": 0.4}]
    l9 = [{"wiki": "frwiki", "heure": 12, "jour_semaine": 2, "vues": 50}]
    return l7, l8, l9


def test_documents_batch_dans_l_index_du_jour_avec_champs_du_mapping():
    actions = construire_documents(JOUR, *_lignes())

    assert {a["_index"] for a in actions} == {"wikipulse-batch-2026.11.03"}
    assert {a["_source"]["indicateur"] for a in actions} == {"ind7", "ind8", "ind9"}
    assert all(a["_source"]["jour"] == "2026-11-03" for a in actions)
    for action in actions:
        assert set(action["_source"]) <= _proprietes("batch")


def test_recharger_une_date_donne_les_memes_ids():
    avant = construire_documents(JOUR, *_lignes())
    l7, l8, l9 = _lignes()
    l7[0]["vues"] = 1000  # la valeur change, pas l'identité du document
    apres = construire_documents(JOUR, l7, l8, l9)

    assert [a["_id"] for a in avant] == [a["_id"] for a in apres]
    assert len({a["_id"] for a in avant}) == 3  # indicateurs différents, ids différents


def test_ind7_id_par_rang_remplace_la_page_quand_le_classement_change():
    un = construire_documents(JOUR, [{"wiki": "frwiki", "titre": "A", "vues": 9, "rang": 1}], [], [])
    autre = construire_documents(JOUR, [{"wiki": "frwiki", "titre": "B", "vues": 9, "rang": 1}], [], [])

    assert un[0]["_id"] == autre[0]["_id"]  # le rang 1 est remplacé, aucun titre ne reste en double


# --- Requêtes du tableau de bord ↔ mapping -----------------------------------------------------


def test_les_requetes_du_tableau_de_bord_n_utilisent_que_des_champs_du_mapping():
    familles = {TEMPS_REEL: "temps-reel", CROISE: "croise", BATCH: "batch"}
    for nom, alias, corps in REQUETES:
        autorises = _proprietes(familles[alias])
        for champ in champs_utilises(corps):
            assert champ.removesuffix(".keyword") in autorises, (nom, champ)


def test_le_titre_est_cherchable_en_text_et_agregeable_en_keyword():
    for famille in ("temps-reel", "croise", "batch"):
        titre = json.loads((TEMPLATES / f"{famille}.json").read_text())["template"]["mappings"]["properties"][
            "titre"
        ]
        assert titre["type"] == "text"
        assert titre["fields"]["keyword"]["type"] == "keyword"


# --- Rétention -----------------------------------------------------------------------------------


def test_purge_selon_la_date_du_nom_et_la_famille():
    aujourdhui = date(2026, 12, 19)
    noms = [
        "wikipulse-temps-reel-2026.12.04",  # 15 jours : trop vieux
        "wikipulse-temps-reel-2026.12.05",  # 14 jours : gardé
        "wikipulse-croise-2026.11.30",  # trop vieux
        "wikipulse-batch-2026.11.01",  # 48 jours, rétention 120 : gardé
        "wikipulse-batch-2026.08.01",  # trop vieux
    ]

    assert index_a_supprimer(noms, aujourdhui) == [
        "wikipulse-batch-2026.08.01",
        "wikipulse-croise-2026.11.30",
        "wikipulse-temps-reel-2026.12.04",
    ]


def test_purge_ignore_tout_ce_qui_n_est_pas_un_index_quotidien_wikipulse():
    ancien = date(2026, 1, 1)
    noms = [
        "wikipulse-temps-reel",  # alias
        ".kibana_8.19.26_001",
        "wikipulse-inconnue-2020.01.01",  # famille inconnue
        "wikipulse-temps-reel-2020.02.30",  # date impossible
        "autre-temps-reel-2020.01.01",
    ]

    assert index_a_supprimer(noms, ancien + timedelta(days=3650)) == []


def test_durees_de_retention_couvrent_la_fenetre_de_correction():
    assert (
        RETENTION_JOURS["batch"] >= 30 + 14
    )  # J+30, plus les 14 jours entre le dernier jour chargé et le rendu


# --- Indicateurs 7, 8 et 9 sur le schéma en étoile -------------------------------------------------


@pytest.fixture
def etoile(spark):
    d0 = datetime(2026, 11, 3, 10)
    fait = spark.createDataFrame(
        [
            (d0, 1, 10, 1, 500),  # frwiki, Dakar, desktop
            (d0, 1, 10, 2, 300),  # frwiki, Dakar, mobile-web
            (d0, 1, 11, 1, 100),  # frwiki, Paris
            (d0, 1, 12, 1, 9999),  # frwiki, Spécial:Recherche : exclue du top
            (d0, 1, 13, 1, 9999),  # frwiki, Main_Page : exclue du top
            (d0, 3, 20, 1, 40),  # enwiki, London
            (d0 + timedelta(hours=2), 2, 30, 2, 70),  # dewiki (hors carte de chaleur)
            (d0 - timedelta(days=1), 1, 10, 1, 7777),  # veille : exclue
        ],
        "ts timestamp, id_wiki long, id_page long, id_acces long, count_views long",
    ).withColumn(
        "total_response_size", __import__("pyspark.sql.functions", fromlist=["lit"]).lit(0).cast("long")
    )
    dim_wiki = spark.createDataFrame(
        [(1, "frwiki"), (2, "dewiki"), (3, "enwiki")], "id_wiki long, wiki string"
    )
    dim_acces = spark.createDataFrame([(1, "desktop"), (2, "mobile-web")], "id_acces long, acces string")
    dim_page = spark.createDataFrame(
        [
            (10, "Dakar"),
            (11, "Paris"),
            (12, "Spécial:Recherche"),
            (13, "Main_Page"),
            (20, "London"),
            (30, "Berlin_Mitte"),
        ],
        "id_page long, titre string",
    )
    heures = [d0, d0 + timedelta(hours=2), d0 - timedelta(days=1)]
    dim_temps = spark.createDataFrame(
        [(h, h.hour, h.isoweekday()) for h in heures], "ts timestamp, heure int, jour_semaine int"
    )
    return vues_du_jour(fait, dim_page, dim_wiki, dim_acces, dim_temps, JOUR)


@pytest.mark.spark
def test_vues_du_jour_exclut_les_autres_jours(etoile):
    assert etoile.agg({"count_views": "sum"}).collect()[0][0] == 500 + 300 + 100 + 9999 * 2 + 40 + 70


@pytest.mark.spark
def test_ind7_top_par_wiki_sans_pages_speciales(etoile):
    lignes = {(r["wiki"], r["rang"]): r.asDict() for r in indicateur7(etoile).collect()}

    assert lignes[("frwiki", 1)]["titre"] == "Dakar"
    assert lignes[("frwiki", 1)]["vues"] == 800  # desktop + mobile
    assert lignes[("frwiki", 2)]["titre"] == "Paris"
    assert ("frwiki", 3) not in lignes  # Spécial:Recherche et Main_Page écartées
    assert lignes[("dewiki", 1)]["titre"] == "Berlin Mitte"  # underscores remplacés


@pytest.mark.spark
def test_ind7_au_plus_vingt_pages_par_wiki(spark):
    fait = spark.createDataFrame(
        [(datetime(2026, 11, 3, 10), 1, i, 1, i + 1) for i in range(TOP + 5)],
        "ts timestamp, id_wiki long, id_page long, id_acces long, count_views long",
    )
    dim_page = spark.createDataFrame([(i, f"P{i:02d}") for i in range(TOP + 5)], "id_page long, titre string")
    vues = vues_du_jour(
        fait,
        dim_page,
        spark.createDataFrame([(1, "frwiki")], "id_wiki long, wiki string"),
        spark.createDataFrame([(1, "desktop")], "id_acces long, acces string"),
        spark.createDataFrame(
            [(datetime(2026, 11, 3, 10), 10, 2)], "ts timestamp, heure int, jour_semaine int"
        ),
        JOUR,
    )

    assert indicateur7(vues).count() == TOP


@pytest.mark.spark
def test_ind8_parts_par_acces_somment_a_un(etoile):
    lignes = {(r["wiki"], r["acces"]): r.asDict() for r in indicateur8(etoile).collect()}

    fr_total = sum(v["part_vues"] for (w, _), v in lignes.items() if w == "frwiki")
    assert fr_total == pytest.approx(1.0, abs=0.001)
    assert lignes[("dewiki", "mobile-web")]["part_vues"] == 1.0


@pytest.mark.spark
def test_ind9_seulement_fr_en_wo_par_heure(etoile):
    lignes = {(r["wiki"], r["heure"]): r.asDict() for r in indicateur9(etoile).collect()}

    assert set(w for w, _ in lignes) == {"frwiki", "enwiki"}  # dewiki n'est pas dans la carte
    assert lignes[("frwiki", 10)]["jour_semaine"] == 2  # le 3 novembre 2026 est un mardi
    assert lignes[("enwiki", 10)]["vues"] == 40
