"""Indicateurs croisés 4, 5 et 6 (#23) : fonctions pures de spark/streaming/croises.py."""

from datetime import datetime

import pytest

from spark.streaming.croises import (
    PAGES_PAR_FENETRE,
    cle_titre,
    cle_titre_pageviews,
    croiser_ind4,
    croiser_ind5,
    croiser_ind6,
    pages_a_enrichir,
)

# Un jeudi : jour_semaine = 4, heure = 12.
JEUDI_12H = datetime(2026, 12, 10, 12, 0)

REF_4 = (
    "wiki string, jour_semaine int, heure int, nb_jours_jour_semaine int, moyenne_jour_semaine double,"
    " nb_jours_total int, moyenne_toutes_journees double"
)


def _ind1(spark, lignes):
    """Lignes (wiki, début de fenêtre, nombre) -> fenêtre d'une minute comme celle de Spark."""
    df = spark.createDataFrame(lignes, "wiki string, debut timestamp, nb_modifications bigint")
    return df.selectExpr(
        "struct(debut as start, debut + interval 1 minute as end) as window", "wiki", "nb_modifications"
    )


def _fenetre_pages(spark, lignes):
    df = spark.createDataFrame(lignes, "wiki string, title string, nb_modifications bigint, debut timestamp")
    return df.selectExpr(
        "struct(debut as start, debut + interval 15 minutes as end) as window",
        "wiki",
        "title",
        "nb_modifications",
    )


# --- Indicateur 4 --------------------------------------------------------------------------------


@pytest.mark.spark
def test_ind4_compare_a_la_moyenne_du_meme_jour_de_semaine(spark):
    ind1 = _ind1(spark, [("frwiki", JEUDI_12H, 30)])
    ref = spark.createDataFrame([("frwiki", 4, 12, 3, 20.0, 21, 10.0)], REF_4)

    ligne = croiser_ind4(ind1, ref).collect()[0].asDict()

    assert ligne["moyenne_historique"] == 20.0
    assert ligne["ecart_pct"] == 50.0  # (30 - 20) / 20
    assert ligne["reference"] == "jour_semaine"
    assert ligne["nb_jours_historique"] == 3


@pytest.mark.spark
def test_ind4_repli_toutes_journees_sous_deux_occurrences(spark):
    ind1 = _ind1(spark, [("frwiki", JEUDI_12H, 15)])
    # Un seul jeudi dans l'archive : on utilise la moyenne de la même heure, tous jours confondus.
    ref = spark.createDataFrame([("frwiki", 4, 12, 1, 99.0, 5, 10.0)], REF_4)

    ligne = croiser_ind4(ind1, ref).collect()[0].asDict()

    assert ligne["reference"] == "toutes_journees"
    assert ligne["moyenne_historique"] == 10.0
    assert ligne["nb_jours_historique"] == 5
    assert ligne["ecart_pct"] == 50.0


@pytest.mark.spark
def test_ind4_exactement_deux_occurrences_suffisent(spark):
    ind1 = _ind1(spark, [("frwiki", JEUDI_12H, 10)])
    ref = spark.createDataFrame([("frwiki", 4, 12, 2, 5.0, 14, 8.0)], REF_4)

    assert croiser_ind4(ind1, ref).collect()[0]["reference"] == "jour_semaine"


@pytest.mark.spark
def test_ind4_wiki_sans_reference_ecarte_et_moyenne_nulle_sans_ecart(spark):
    ind1 = _ind1(spark, [("frwiki", JEUDI_12H, 4), ("wowiki", JEUDI_12H, 1), ("enwiki", JEUDI_12H, 9)])
    ref = spark.createDataFrame(
        [("frwiki", 4, 12, 3, 0.0, 21, 0.0), ("wowiki", 3, 12, 3, 1.0, 21, 1.0)],  # wowiki : autre jour
        REF_4,
    )

    lignes = {r["wiki"]: r.asDict() for r in croiser_ind4(ind1, ref).collect()}

    assert set(lignes) == {"frwiki"}  # enwiki sans référence, wowiki sans ce jour de semaine
    assert lignes["frwiki"]["ecart_pct"] is None  # division par une moyenne nulle évitée


@pytest.mark.spark
def test_ind4_jour_de_semaine_commence_le_lundi(spark):
    lundi = datetime(2026, 12, 14, 0, 30)
    dimanche = datetime(2026, 12, 13, 23, 59)
    ind1 = _ind1(spark, [("frwiki", lundi, 1), ("frwiki", dimanche, 1)])
    ref = spark.createDataFrame([("frwiki", 1, 0, 2, 1.0, 2, 1.0), ("frwiki", 7, 23, 2, 2.0, 2, 2.0)], REF_4)

    moyennes = sorted(r["moyenne_historique"] for r in croiser_ind4(ind1, ref).collect())

    assert moyennes == [1.0, 2.0]  # lundi = 1, dimanche = 7 (comme gold.dim_temps)


# --- Indicateur 5 --------------------------------------------------------------------------------


@pytest.mark.spark
def test_cles_de_titre_flux_et_pageviews_se_rejoignent(spark):
    df = spark.createDataFrame(
        [("Jean Dupont", "Jean_Dupont"), ("Café", "Caf%C3%A9"), ("100 %", "100_%"), ("A+B", "A+B")],
        "flux string, vues string",
    )

    lignes = df.select(cle_titre("flux").alias("a"), cle_titre_pageviews("vues").alias("b")).collect()

    assert [(r["a"], r["b"]) for r in lignes] == [
        ("Jean_Dupont", "Jean_Dupont"),
        ("Café", "Café"),
        ("100_%", "100_%"),  # « % » invalide : titre gardé
        ("A+B", "A+B"),  # le « + » n'est pas lu comme une espace
    ]


@pytest.mark.spark
def test_ind5_ajoute_les_vues_et_garde_les_pages_sans_historique(spark):
    pages = _fenetre_pages(
        spark,
        [
            ("frwiki", "Jean Dupont", 7, JEUDI_12H),
            ("frwiki", "Sujet nouveau", 5, JEUDI_12H),
        ],
    )
    vues = spark.createDataFrame(
        [("frwiki", "Jean_Dupont", 12000.0, 14)],
        "wiki string, titre string, vues_moyennes_jour double, nb_jours int",
    )

    lignes = {r["titre"]: r.asDict() for r in croiser_ind5(pages_a_enrichir(pages), vues).collect()}

    assert lignes["Jean Dupont"]["vues_moyennes_jour"] == 12000.0
    assert lignes["Jean Dupont"]["nb_jours_historique"] == 14
    assert lignes["Jean Dupont"]["nb_modifications"] == 7
    assert lignes["Sujet nouveau"]["vues_moyennes_jour"] is None  # absent de l'historique
    assert set(lignes["Sujet nouveau"]) == {
        "window", "wiki", "titre", "nb_modifications", "vues_moyennes_jour", "nb_jours_historique"
    }  # fmt: skip


@pytest.mark.spark
def test_ind5_seuil_et_limite_par_fenetre(spark):
    beaucoup = [("frwiki", f"Page {i:03d}", 3 + i, JEUDI_12H) for i in range(PAGES_PAR_FENETRE + 5)]
    pages = _fenetre_pages(spark, [*beaucoup, ("frwiki", "Une seule modification", 1, JEUDI_12H)])

    gardees = {r["title"]: r["nb_modifications"] for r in pages_a_enrichir(pages).collect()}

    assert len(gardees) == PAGES_PAR_FENETRE
    assert "Une seule modification" not in gardees  # sous le seuil
    assert "Page 000" not in gardees  # les moins modifiées sont écartées
    assert f"Page {PAGES_PAR_FENETRE + 4:03d}" in gardees


# --- Indicateur 6 --------------------------------------------------------------------------------


def _fenetre_heure(spark, lignes):
    df = spark.createDataFrame(lignes, "wiki string, debut timestamp, nb_modifications bigint")
    return df.selectExpr(
        "struct(debut as start, debut + interval 1 hour as end) as window", "wiki", "nb_modifications"
    )


@pytest.mark.spark
def test_ind6_modifications_pour_100000_vues(spark):
    # Fenêtre 10:00 -> 11:00 : dernière minute 10:59, donc heure de référence 10.
    modifs = _fenetre_heure(spark, [("frwiki", datetime(2026, 12, 10, 10, 0), 600)])
    vues = spark.createDataFrame(
        [("frwiki", 10, 14, 2_000_000.0), ("frwiki", 11, 14, 1.0)],
        "wiki string, heure int, nb_jours int, vues_moyennes_heure double",
    )

    ligne = croiser_ind6(modifs, vues).collect()[0].asDict()

    assert ligne["modifs_pour_100k_vues"] == 30.0  # 600 / 2 000 000 x 100 000
    assert ligne["vues_historiques_heure"] == 2_000_000.0
    assert ligne["nb_jours_historique"] == 14


@pytest.mark.spark
def test_ind6_fenetre_a_cheval_sur_deux_heures_utilise_la_derniere(spark):
    modifs = _fenetre_heure(spark, [("frwiki", datetime(2026, 12, 10, 10, 5), 100)])  # 10:05 -> 11:05
    vues = spark.createDataFrame(
        [("frwiki", 10, 14, 1_000_000.0), ("frwiki", 11, 14, 500_000.0)],
        "wiki string, heure int, nb_jours int, vues_moyennes_heure double",
    )

    assert croiser_ind6(modifs, vues).collect()[0]["vues_historiques_heure"] == 500_000.0


@pytest.mark.spark
def test_ind6_ignore_les_wikis_sans_vues(spark):
    modifs = _fenetre_heure(
        spark, [("frwiki", datetime(2026, 12, 10, 10, 0), 5), ("wowiki", datetime(2026, 12, 10, 10, 0), 1)]
    )
    vues = spark.createDataFrame(
        [("frwiki", 10, 14, 0.0)], "wiki string, heure int, nb_jours int, vues_moyennes_heure double"
    )

    assert (
        croiser_ind6(modifs, vues).count() == 0
    )  # frwiki : 0 vue (division évitée), wowiki : pas de référence
