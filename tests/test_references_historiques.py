"""Références historiques des indicateurs croisés (#23) : spark/batch/references_historiques.py."""

from datetime import date, datetime, timedelta

import pytest

from spark.batch.references_historiques import (
    MINUTES_COUVERTES_MIN,
    lire_arguments,
    reference_modifs_horaires,
    reference_vues_horaires,
    reference_vues_pages,
)


def _evenements(jour, heure, wiki, nb_edits, minutes=MINUTES_COUVERTES_MIN):
    """nb_edits modifications de `wiki`, étalées sur `minutes` minutes, plus des événements `log`
    de frwiki qui couvrent les minutes (le flux produit toujours quelque chose)."""
    debut = datetime.combine(jour, datetime.min.time()) + timedelta(hours=heure)
    lignes = [(debut + timedelta(minutes=i % minutes, seconds=1), wiki, "edit") for i in range(nb_edits)]
    lignes += [(debut + timedelta(minutes=m, seconds=2), "frwiki", "log") for m in range(minutes)]
    return lignes


def _silver(spark, lignes):
    return spark.createDataFrame(lignes, "ts timestamp, wiki string, type string")


@pytest.mark.spark
def test_moyenne_par_minute_et_comptage_des_jours(spark):
    # Deux jeudis, 12 h : 120 modifications de frwiki le premier, 240 le second -> 360 / (2 x 60) = 3,0
    jeudis = [datetime(2026, 12, 3).date(), datetime(2026, 12, 10).date()]
    lignes = _evenements(jeudis[0], 12, "frwiki", 120) + _evenements(jeudis[1], 12, "frwiki", 240)

    ref = {
        (r["wiki"], r["jour_semaine"], r["heure"]): r.asDict()
        for r in reference_modifs_horaires(_silver(spark, lignes)).collect()
    }

    ligne = ref[("frwiki", 4, 12)]  # jeudi = 4
    assert ligne["nb_jours_jour_semaine"] == 2
    assert ligne["moyenne_jour_semaine"] == 3.0
    assert ligne["nb_jours_total"] == 2
    assert ligne["moyenne_toutes_journees"] == 3.0


@pytest.mark.spark
def test_un_wiki_sans_modification_compte_pour_zero(spark):
    jeudi = datetime(2026, 12, 10).date()
    ref = {
        r["wiki"]: r.asDict()
        for r in reference_modifs_horaires(_silver(spark, _evenements(jeudi, 12, "frwiki", 60)))
        .where("jour_semaine = 4")
        .collect()
    }

    assert ref["frwiki"]["moyenne_jour_semaine"] == pytest.approx(1 / 1)  # 60 modifications / 60 minutes
    assert ref["wowiki"]["moyenne_jour_semaine"] == 0.0  # le jour est couvert, wowiki n'a rien eu
    assert ref["wowiki"]["nb_jours_jour_semaine"] == 1


@pytest.mark.spark
def test_repli_toutes_journees_calcule_sur_plusieurs_jours_de_semaine(spark):
    jeudi, vendredi = datetime(2026, 12, 10).date(), datetime(2026, 12, 11).date()
    lignes = _evenements(jeudi, 8, "enwiki", 60) + _evenements(vendredi, 8, "enwiki", 180)

    ref = {
        (r["wiki"], r["jour_semaine"]): r.asDict()
        for r in reference_modifs_horaires(_silver(spark, lignes)).where("heure = 8").collect()
    }

    jeudi_ligne = ref[("enwiki", 4)]
    assert jeudi_ligne["nb_jours_jour_semaine"] == 1  # un seul jeudi : le repli sera utilisé
    assert jeudi_ligne["moyenne_jour_semaine"] == 1.0
    assert jeudi_ligne["nb_jours_total"] == 2
    assert jeudi_ligne["moyenne_toutes_journees"] == 2.0  # (60 + 180) / (2 x 60)


@pytest.mark.spark
def test_jour_de_semaine_absent_de_l_archive_garde_le_repli(spark):
    jeudi = datetime(2026, 12, 10).date()
    lignes = _evenements(jeudi, 8, "enwiki", 60)

    ref = reference_modifs_horaires(_silver(spark, lignes)).where("wiki = 'enwiki' AND jour_semaine = 3")
    mercredi = ref.collect()[0]

    assert mercredi["nb_jours_jour_semaine"] == 0
    assert mercredi["moyenne_jour_semaine"] is None
    assert mercredi["moyenne_toutes_journees"] == 1.0


@pytest.mark.spark
def test_heure_partiellement_couverte_ignoree(spark):
    jeudi = datetime(2026, 12, 10).date()
    complet = _evenements(jeudi, 12, "frwiki", 60)
    partiel = _evenements(jeudi, 13, "frwiki", 60, minutes=MINUTES_COUVERTES_MIN - 1)  # collecte coupée

    heures = {r["heure"] for r in reference_modifs_horaires(_silver(spark, complet + partiel)).collect()}

    assert heures == {12}


@pytest.mark.spark
def test_seuls_les_types_edit_et_new_et_les_wikis_suivis_comptent(spark):
    jeudi = datetime(2026, 12, 10).date()
    debut = datetime.combine(jeudi, datetime.min.time()) + timedelta(hours=12)
    lignes = _evenements(jeudi, 12, "frwiki", 60) + [
        (debut + timedelta(minutes=1), "frwiki", "new"),
        (debut + timedelta(minutes=1), "commonswiki", "edit"),  # wiki non suivi
    ]

    jeudis = reference_modifs_horaires(_silver(spark, lignes)).where("jour_semaine = 4")
    ref = {r["wiki"]: r.asDict() for r in jeudis.collect()}

    assert "commonswiki" not in ref
    assert ref["frwiki"]["moyenne_jour_semaine"] == pytest.approx(
        61 / 60, abs=1e-4
    )  # 60 edit + 1 new, pas les log


@pytest.mark.spark
def test_vues_par_page_moyenne_sur_les_jours_et_titres_normalises(spark):
    fait = spark.createDataFrame(
        [
            (datetime(2026, 11, 1, 10), 1, 100),  # Café (titre encodé)
            (datetime(2026, 11, 1, 11), 2, 50),  # Café, autre accès
            (datetime(2026, 11, 2, 10), 1, 150),
            (datetime(2026, 11, 2, 10), 3, 40),  # Dakar
        ],
        "ts timestamp, id_page long, count_views long",
    )
    dim_page = spark.createDataFrame(
        [(1, "frwiki", "Caf%C3%A9"), (2, "frwiki", "Café"), (3, "frwiki", "Dakar")],
        "id_page long, wiki string, titre string",
    )

    ref = {r["titre"]: r.asDict() for r in reference_vues_pages(fait, dim_page).collect()}

    assert set(ref) == {"Café", "Dakar"}  # les deux écritures de « Café » sont fusionnées
    assert ref["Café"]["vues_totales"] == 300
    assert ref["Café"]["nb_jours"] == 2
    assert ref["Café"]["vues_moyennes_jour"] == 150.0
    assert ref["Dakar"]["vues_moyennes_jour"] == 20.0  # 40 vues sur 2 jours d'historique


@pytest.mark.spark
def test_vues_par_heure_du_jour(spark):
    fait = spark.createDataFrame(
        [
            (datetime(2026, 11, 1, 10), 1, 100),
            (datetime(2026, 11, 1, 10), 1, 50),  # deux pages la même heure : additionnées
            (datetime(2026, 11, 2, 10), 1, 250),
            (datetime(2026, 11, 2, 11), 1, 9),
        ],
        "ts timestamp, id_wiki long, count_views long",
    )
    dim_wiki = spark.createDataFrame([(1, "frwiki")], "id_wiki long, wiki string")

    ref = {r["heure"]: r.asDict() for r in reference_vues_horaires(fait, dim_wiki).collect()}

    assert ref[10]["nb_jours"] == 2
    assert ref[10]["vues_moyennes_heure"] == 200.0  # (150 + 250) / 2
    assert ref[11]["vues_moyennes_heure"] == 9.0


def test_arguments_de_la_ligne_de_commande():
    args = lire_arguments(["--date", "2026-12-19"])
    assert (args.date, args.refs) == (date(2026, 12, 19), "toutes")
    assert lire_arguments(["--date", "2026-12-19", "--refs", "modifs"]).refs == "modifs"
    with pytest.raises(SystemExit):
        lire_arguments(["--refs", "modifs"])  # --date obligatoire
