"""Restitution Elasticsearch des indicateurs batch et rétention (#24)."""

import json
import re
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from serving.load_gold import (
    MOTIF_DISCUSSION,
    MOTIF_ESPACES_DE_NOMS,
    PAGES_ACCUEIL,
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


# --- Indicateur 7 : top 20 lu dans gold.top_pages_jour, même filtre que le SQL ---------------------------


def _litteraux_sql():
    """Liste NOT IN et deux motifs NOT RLIKE de la requête 1 de sql/analytique.sql, littéraux SQL décodés."""
    sql = (Path(__file__).parent.parent / "sql" / "analytique.sql").read_text(encoding="utf-8")
    sql = sql.split("-- 2.")[0]  # la requête 1 seulement : les suivantes ont leurs propres filtres
    liste = re.search(r"titre NOT IN \((.*?)\)", sql, re.S).group(1)
    motifs = re.findall(r"titre NOT RLIKE '((?:[^']|'')*)'", sql)
    deux_barres, une_barre = (
        "\\\\",
        "\\",
    )  # dans un littéral SQL, deux barres obliques donnent une barre pour la regex
    return tuple(re.findall(r"'([^']*)'", liste)), [m.replace(deux_barres, une_barre) for m in motifs]


def test_le_filtre_des_non_articles_est_celui_de_sql_analytique():
    accueil, motifs = _litteraux_sql()

    assert accueil == PAGES_ACCUEIL
    assert motifs == [MOTIF_ESPACES_DE_NOMS, MOTIF_DISCUSSION]


@pytest.mark.spark
def test_ind7_ecarte_les_non_articles_comme_le_sql(spark):
    titres = [
        ("frwiki", "Dakar", 900),
        ("frwiki", "Paris", 700),
        ("frwiki", "Spécial:Recherche", 9999),
        ("frwiki", "Wikipédia:Accueil_principal", 9999),
        ("frwiki", "Discussion_utilisateur:Jean", 9999),
        ("frwiki", "Utilisateur:Jean", 9999),
        ("arwiki", "الصفحة_الرئيسة", 9999),
        ("arwiki", "مستخدم:علي", 9999),
        ("ptwiki", "Usuário(a):Maria", 9999),
        ("wowiki", "Xët_wu_njëkk", 9999),
        ("wowiki", "Dakar", 40),
        ("enwiki", "Main_Page", 9999),
        ("enwiki", "User_talk:Bob", 9999),
        ("enwiki", "London", 500),
    ]
    top = spark.createDataFrame(
        [(JOUR, w, t, v) for w, t, v in titres], "date date, wiki string, titre string, vues long"
    )

    lignes = {(r["wiki"], r["rang"]): r.asDict() for r in indicateur7(top).collect()}

    assert set(lignes) == {("frwiki", 1), ("frwiki", 2), ("wowiki", 1), ("enwiki", 1)}
    assert lignes[("frwiki", 1)]["titre"] == "Dakar"
    assert lignes[("frwiki", 2)]["titre"] == "Paris"
    assert lignes[("wowiki", 1)]["titre"] == "Dakar"  # la page d'accueil wolof est écartée
    assert lignes[("enwiki", 1)]["titre"] == "London"


@pytest.mark.spark
def test_ind7_au_plus_vingt_pages_par_wiki_et_titres_lisibles(spark):
    pages = [(JOUR, "frwiki", f"Page_{i:03d}", i + 1) for i in range(TOP + 5)] + [
        (JOUR, "frwiki", "Caf%C3%A9", 10_000)
    ]
    top = spark.createDataFrame(pages, "date date, wiki string, titre string, vues long")

    lignes = indicateur7(top).collect()

    assert len(lignes) == TOP
    premier = min(lignes, key=lambda r: r["rang"])
    assert (premier["rang"], premier["titre"]) == (1, "Café")  # décodé, plus gros score
    assert all("_" not in r["titre"] for r in lignes)  # underscores remplacés


# --- Indicateurs 8 et 9 sur le schéma en étoile -----------------------------------------------------------


@pytest.fixture
def etoile(spark):
    d0 = datetime(2026, 11, 3, 10)
    fait = spark.createDataFrame(
        [
            (d0, 1, 1, 500),  # frwiki, desktop
            (d0, 1, 2, 300),  # frwiki, mobile-web
            (d0, 1, 1, 100),
            (d0, 3, 1, 40),  # enwiki
            (d0 + timedelta(hours=2), 2, 2, 70),  # dewiki (hors carte de chaleur)
            (d0 - timedelta(days=1), 1, 1, 7777),  # veille : exclue
        ],
        "ts timestamp, id_wiki long, id_acces long, count_views long",
    )
    dim_wiki = spark.createDataFrame(
        [(1, "frwiki"), (2, "dewiki"), (3, "enwiki")], "id_wiki long, wiki string"
    )
    dim_acces = spark.createDataFrame([(1, "desktop"), (2, "mobile-web")], "id_acces long, acces string")
    heures = [d0, d0 + timedelta(hours=2), d0 - timedelta(days=1)]
    dim_temps = spark.createDataFrame(
        [(h, h.hour, h.isoweekday()) for h in heures], "ts timestamp, heure int, jour_semaine int"
    )
    return vues_du_jour(fait, dim_wiki, dim_acces, dim_temps, JOUR)


@pytest.mark.spark
def test_vues_du_jour_exclut_les_autres_jours(etoile):
    assert etoile.agg({"count_views": "sum"}).collect()[0][0] == 500 + 300 + 100 + 40 + 70
    assert "titre" not in etoile.columns  # pas de jointure avec dim_page


@pytest.mark.spark
def test_ind8_parts_par_acces_somment_a_un(etoile):
    lignes = {(r["wiki"], r["acces"]): r.asDict() for r in indicateur8(etoile).collect()}

    fr_total = sum(v["part_vues"] for (w, _), v in lignes.items() if w == "frwiki")
    assert fr_total == pytest.approx(1.0, abs=0.001)
    assert lignes[("frwiki", "desktop")]["vues"] == 600
    assert lignes[("dewiki", "mobile-web")]["part_vues"] == 1.0


@pytest.mark.spark
def test_ind9_seulement_fr_en_wo_par_heure(etoile):
    lignes = {(r["wiki"], r["heure"]): r.asDict() for r in indicateur9(etoile).collect()}

    assert {w for w, _ in lignes} == {"frwiki", "enwiki"}  # dewiki n'est pas dans la carte
    assert lignes[("frwiki", 10)]["jour_semaine"] == 2  # le 3 novembre 2026 est un mardi
    assert lignes[("enwiki", 10)]["vues"] == 40
    assert lignes[("frwiki", 10)]["vues"] == 900
