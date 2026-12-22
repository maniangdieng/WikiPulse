
"""Restitution Elasticsearch des indicateurs batch et rétention (#24)."""

import json
import re
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from serving.load_gold import (
    MOTIF_DISCUSSION,
    MOTIF_ESPACES_DE_NOMS,
    PAGES_ACCUEIL,
    TOP,
    construire_documents,
    est_article,
    indicateur7,
    indicateur8,
    indicateur9,
    titre_lisible,
    vues_du_jour,
)
from serving.mesurer_requetes import (
    BATCH,
    CROISE,
    REQUETES,
    TEMPS_REEL,
    champs_utilises,
)
from serving.purger_index import RETENTION_JOURS, index_a_supprimer


@pytest.fixture(scope="module")
def spark():
    """Crée une session Spark pour les tests."""
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("test_serving_batch")
        .getOrCreate()
    )

    yield session

    session.stop()


TEMPLATES = Path(__file__).parent.parent / "serving" / "templates"
JOUR = date(2026, 11, 3)


def _proprietes(famille):
    """Retourne les champs déclarés dans le mapping Elasticsearch."""
    chemin = TEMPLATES / f"{famille}.json"

    return set(
        json.loads(chemin.read_text())["template"]["mappings"]["properties"]
    )


# --- Documents ----------------------------------------------------------------


def _lignes():
    """Données de test pour les trois indicateurs."""
    l7 = [
        {"wiki": "frwiki", "titre": "Dakar", "vues": 900, "rang": 1}
    ]

    l8 = [
        {"wiki": "frwiki", "acces": "desktop", "vues": 600, "part_vues": 0.4}
    ]

    l9 = [
        {"wiki": "frwiki", "heure": 12, "jour_semaine": 2, "vues": 50}
    ]

    return l7, l8, l9


def test_documents_batch_dans_l_index_du_jour_avec_champs_du_mapping():
    actions = construire_documents(JOUR, *_lignes())

    assert {a["_index"] for a in actions} == {
        "wikipulse-batch-2026.11.03"
    }

    assert {a["_source"]["indicateur"] for a in actions} == {
        "ind7", "ind8", "ind9"
    }

    assert all(
        a["_source"]["jour"] == "2026-11-03"
        for a in actions
    )

    for action in actions:
        assert set(action["_source"]) <= _proprietes("batch")


def test_recharger_une_date_donne_les_memes_ids():
    avant = construire_documents(JOUR, *_lignes())

    l7, l8, l9 = _lignes()
    l7[0]["vues"] = 1000  # La valeur change, pas l'identité du document.

    apres = construire_documents(JOUR, l7, l8, l9)

    assert [a["_id"] for a in avant] == [a["_id"] for a in apres]
    assert len({a["_id"] for a in avant}) == 3


def test_ind7_id_par_rang_remplace_la_page_quand_le_classement_change():
    un = construire_documents(
        JOUR,
        [{"wiki": "frwiki", "titre": "A", "vues": 9, "rang": 1}],
        [],
        [],
    )

    autre = construire_documents(
        JOUR,
        [{"wiki": "frwiki", "titre": "B", "vues": 9, "rang": 1}],
        [],
        [],
    )

    assert un[0]["_id"] == autre[0]["_id"]


# --- Requêtes du tableau de bord ↔ mapping ------------------------------------


def test_les_requetes_du_tableau_de_bord_n_utilisent_que_des_champs_du_mapping():
    familles = {
        TEMPS_REEL: "temps-reel",
        CROISE: "croise",
        BATCH: "batch",
    }

    for nom, alias, corps in REQUETES:
        autorises = _proprietes(familles[alias])

        for champ in champs_utilises(corps):
            assert champ.removesuffix(".keyword") in autorises, (nom, champ)


def test_le_titre_est_cherchable_en_text_et_agregeable_en_keyword():
    for famille in ("temps-reel", "croise", "batch"):
        titre = json.loads(
            (TEMPLATES / f"{famille}.json").read_text()
        )["template"]["mappings"]["properties"]["titre"]

        assert titre["type"] == "text"
        assert titre["fields"]["keyword"]["type"] == "keyword"


# --- Rétention ----------------------------------------------------------------


def test_purge_selon_la_date_du_nom_et_la_famille():
    aujourdhui = date(2026, 12, 19)

    noms = [
        "wikipulse-temps-reel-2026.12.04",
        "wikipulse-temps-reel-2026.12.05",
        "wikipulse-croise-2026.11.30",
        "wikipulse-batch-2026.11.01",
        "wikipulse-batch-2026.08.01",
    ]

    assert index_a_supprimer(noms, aujourdhui) == [
        "wikipulse-batch-2026.08.01",
        "wikipulse-croise-2026.11.30",
        "wikipulse-temps-reel-2026.12.04",
    ]


def test_purge_ignore_tout_ce_qui_n_est_pas_un_index_quotidien_wikipulse():
    ancien = date(2026, 1, 1)

    noms = [
        "wikipulse-temps-reel",
        ".kibana_8.19.26_001",
        "wikipulse-inconnue-2020.01.01",
        "wikipulse-temps-reel-2020.02.30",
        "autre-temps-reel-2020.01.01",
    ]

    assert index_a_supprimer(
        noms,
        ancien + timedelta(days=3650),
    ) == []


def test_durees_de_retention_couvrent_la_fenetre_de_correction():
    assert RETENTION_JOURS["batch"] >= 30 + 14


# --- Indicateur 7 : top 20 et filtre des non-articles -------------------------




def _litteraux_sql():
    """Récupère les filtres de la première requête SQL."""
    sql = (
        Path(__file__).parent.parent / "sql" / "analytique.sql"
    ).read_text(encoding="utf-8")

    sql = sql.split("-- 2.")[0]

    liste_match = re.search(
        r"(?:titre|titre_decode)\s+NOT IN\s*\((.*?)\)",
        sql,
        re.S,
    )

    assert liste_match is not None, "Clause NOT IN introuvable dans la requête SQL."

    liste = liste_match.group(1)

    motifs = re.findall(
        r"(?:titre|titre_decode)\s+NOT RLIKE\s+'((?:[^']|'')*)'",
        sql,
    )

    def normaliser_motif(motif):
        """Normalise les échappements des expressions régulières SQL."""

        while "\\\\" in motif:
            motif = motif.replace("\\\\", "\\")

        motif = re.sub(r"\\+_", "_", motif)

        return motif

    motifs_normalises = [normaliser_motif(m) for m in motifs]



    return (
        tuple(re.findall(r"'([^']*)'", liste)),
        motifs_normalises,
    )




def test_le_filtre_des_non_articles_est_celui_de_sql_analytique():
    accueil, motifs = _litteraux_sql()

    assert accueil == PAGES_ACCUEIL
    assert motifs == [
        MOTIF_ESPACES_DE_NOMS,
        MOTIF_DISCUSSION,
    ]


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
        [
            (JOUR, wiki, titre, vues)
            for wiki, titre, vues in titres
        ],
        "date date, wiki string, titre string, vues long",
    )

    lignes = {
        (r["wiki"], r["rang"]): r.asDict()
        for r in indicateur7(top).collect()
    }

    assert set(lignes) == {
        ("frwiki", 1),
        ("frwiki", 2),
        ("wowiki", 1),
        ("enwiki", 1),
    }

    assert lignes[("frwiki", 1)]["titre"] == "Dakar"
    assert lignes[("frwiki", 2)]["titre"] == "Paris"
    assert lignes[("wowiki", 1)]["titre"] == "Dakar"
    assert lignes[("enwiki", 1)]["titre"] == "London"


@pytest.mark.spark
def test_ind7_decode_les_titres_avant_le_filtrage(spark):
    """Vérifie les titres encodés et l'espace de noms wolof Ndimbal."""
    titres = spark.createDataFrame(
        [
            ("Special%3ASearch",),
            ("Ndimbal:Dalal-jàmm",),
            ("Caf%C3%A9_noir",),
            ("Article_de_test",),
        ],
        ["titre"],
    )

    resultats = titres.select(
        "titre",
        est_article(F.col("titre")).alias("est_article"),
        titre_lisible(F.col("titre")).alias("titre_lisible"),
    ).collect()

    par_titre = {
        r["titre"]: r.asDict()
        for r in resultats
    }

    assert par_titre["Special%3ASearch"]["est_article"] is False
    assert par_titre["Ndimbal:Dalal-jàmm"]["est_article"] is False

    assert par_titre["Caf%C3%A9_noir"]["est_article"] is True
    assert par_titre["Caf%C3%A9_noir"]["titre_lisible"] == "Café noir"

    assert par_titre["Article_de_test"]["est_article"] is True


@pytest.mark.spark
def test_ind7_au_plus_vingt_pages_par_wiki_et_titres_lisibles(spark):
    pages = [
        (JOUR, "frwiki", f"Page_{i:03d}", i + 1)
        for i in range(TOP + 5)
    ]

    pages += [
        (JOUR, "frwiki", "Caf%C3%A9", 10_000)
    ]

    top = spark.createDataFrame(
        pages,
        "date date, wiki string, titre string, vues long",
    )

    lignes = indicateur7(top).collect()

    assert len(lignes) == TOP

    premier = min(lignes, key=lambda r: r["rang"])

    assert (premier["rang"], premier["titre"]) == (1, "Café")
    assert all("_" not in r["titre"] for r in lignes)


# --- Indicateurs 8 et 9 sur le schéma en étoile -------------------------------


@pytest.fixture
def etoile(spark):
    d0 = datetime(2026, 11, 3, 10)

    fait = spark.createDataFrame(
        [
            (d0, 1, 1, 500),  # frwiki, desktop
            (d0, 1, 2, 300),  # frwiki, mobile-web
            (d0, 1, 1, 100),
            (d0, 3, 1, 40),   # enwiki
            (d0 + timedelta(hours=2), 2, 2, 70),  # dewiki
            (d0 - timedelta(days=1), 1, 1, 7777),  # veille
        ],
        "ts timestamp, id_wiki long, id_acces long, count_views long",
    )

    dim_wiki = spark.createDataFrame(
        [
            (1, "frwiki"),
            (2, "dewiki"),
            (3, "enwiki"),
        ],
        "id_wiki long, wiki string",
    )

    dim_acces = spark.createDataFrame(
        [
            (1, "desktop"),
            (2, "mobile-web"),
        ],
        "id_acces long, acces string",
    )

    heures = [
        d0,
        d0 + timedelta(hours=2),
        d0 - timedelta(days=1),
    ]

    dim_temps = spark.createDataFrame(
        [
            (h, h.hour, h.isoweekday())
            for h in heures
        ],
        "ts timestamp, heure int, jour_semaine int",
    )

    return vues_du_jour(
        fait,
        dim_wiki,
        dim_acces,
        dim_temps,
        JOUR,
    )


@pytest.mark.spark
def test_vues_du_jour_exclut_les_autres_jours(etoile):
    total = etoile.agg({"count_views": "sum"}).collect()[0][0]

    assert total == 500 + 300 + 100 + 40 + 70
    assert "titre" not in etoile.columns


@pytest.mark.spark
def test_ind8_parts_par_acces_somment_a_un(etoile):
    lignes = {
        (r["wiki"], r["acces"]): r.asDict()
        for r in indicateur8(etoile).collect()
    }

    fr_total = sum(
        v["part_vues"]
        for (wiki, _), v in lignes.items()
        if wiki == "frwiki"
    )

    assert fr_total == pytest.approx(1.0, abs=0.001)
    assert lignes[("frwiki", "desktop")]["vues"] == 600
    assert lignes[("dewiki", "mobile-web")]["part_vues"] == 1.0


@pytest.mark.spark
def test_ind9_seulement_fr_en_wo_par_heure(etoile):
    lignes = {
        (r["wiki"], r["heure"]): r.asDict()
        for r in indicateur9(etoile).collect()
    }

    assert {wiki for wiki, _ in lignes} == {"frwiki", "enwiki"}

    # Le 3 novembre 2026 est un mardi.
    assert lignes[("frwiki", 10)]["jour_semaine"] == 2

    assert lignes[("enwiki", 10)]["vues"] == 40
    assert lignes[("frwiki", 10)]["vues"] == 900
