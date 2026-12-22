"""Indicateurs croisés flux × historique (#23) : fonctions pures DataFrame -> DataFrame.

Le streaming calcule des agrégats fenêtrés (indicateurs 1, 3 et la modification de la dernière
heure) ; ce module les rapproche d'une table de référence pré-agrégée en gold
(spark/batch/references_historiques.py). La jointure est « stream-statique légère » : à chaque
micro-lot, on joint le lot (quelques centaines de lignes) à la référence relue dans Iceberg,
jamais le flux entier.

Indicateur 4 : modifications par minute / moyenne historique de la même heure et du même
               jour de semaine (écart en %). Repli : même heure, tous jours confondus, tant
               que le jour de semaine a moins de MIN_OCCURRENCES occurrences dans l'archive.
Indicateur 5 : pages les plus modifiées en direct + vues moyennes par jour sur l'historique.
Indicateur 6 : intensité éditoriale = modifications de la dernière heure pour 100 000 vues
               historiques à la même heure.

Ces fonctions ne lisent ni n'écrivent aucune table : les tests leur passent des DataFrames.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# Sous ce nombre d'occurrences d'un jour de semaine dans l'archive, on utilise la moyenne de
# la même heure tous jours confondus (retour de l'enseignante, docs/retour-cadrage.md).
MIN_OCCURRENCES = 2

REFERENCE_JOUR_SEMAINE = "jour_semaine"
REFERENCE_TOUTES_JOURNEES = "toutes_journees"

# Indicateur 5 : une page n'est enrichie qu'à partir de ce nombre de modifications sur 15 min,
# et seules les PAGES_PAR_FENETRE premières de chaque (fenêtre, wiki) sont retenues dans un lot.
SEUIL_MODIFICATIONS_IND5 = 2
PAGES_PAR_FENETRE = 20

POUR_VUES = 100_000  # indicateur 6 : modifications pour 100 000 vues


def cle_titre(titre: str | Column) -> Column:
    """Titre du flux (« Jean Dupont ») -> titre de la référence (« Jean_Dupont »).

    Les fichiers Pageviews écrivent les espaces en « _ » ; EventStreams les garde.
    """
    colonne = F.col(titre) if isinstance(titre, str) else titre
    return F.regexp_replace(colonne, " ", "_")


def cle_titre_pageviews(titre: str | Column) -> Column:
    """Titre Pageviews -> clé de jointure : décode les « %C3%A9 » et garde le titre sinon.

    `try_url_decode` renvoie NULL si le titre contient un « % » qui n'est pas un code valide
    (par exemple « 100% ») : on garde alors le titre tel quel. Le « + » est protégé, car
    url_decode le lirait comme une espace.
    """
    colonne = F.col(titre) if isinstance(titre, str) else titre
    protege = F.regexp_replace(colonne, r"\+", "%2B")
    return F.coalesce(F.try_url_decode(protege), colonne)


# --- Indicateur 4 --------------------------------------------------------------------------------


def croiser_ind4(ind1: DataFrame, reference: DataFrame) -> DataFrame:
    """Compare les modifications par minute (indicateur 1) à la moyenne historique.

    ind1       : window, wiki, nb_modifications (fenêtres d'une minute).
    reference  : lake.gold.ref_modifs_horaires (wiki, jour_semaine, heure, nb_jours_jour_semaine,
                 moyenne_jour_semaine, nb_jours_total, moyenne_toutes_journees).
    Un wiki sans référence (jamais vu dans l'archive à cette heure) est écarté.

    Sortie : window, wiki, nb_modifications, moyenne_historique, ecart_pct, reference,
    nb_jours_historique.
    """
    debut = F.col("window.start")
    cles = ind1.select(
        "window",
        "wiki",
        "nb_modifications",
        (F.weekday(debut) + 1).alias("jour_semaine"),  # 1 = lundi … 7 = dimanche, comme dim_temps
        F.hour(debut).alias("heure"),
    )
    joint = cles.join(reference, ["wiki", "jour_semaine", "heure"], "inner")

    assez_de_jours = F.col("nb_jours_jour_semaine") >= MIN_OCCURRENCES
    moyenne = F.when(assez_de_jours, F.col("moyenne_jour_semaine")).otherwise(
        F.col("moyenne_toutes_journees")
    )
    nb_jours = F.when(assez_de_jours, F.col("nb_jours_jour_semaine")).otherwise(F.col("nb_jours_total"))
    ecart = F.when(moyenne > 0, F.round((F.col("nb_modifications") - moyenne) / moyenne * 100, 1))

    return joint.select(
        "window",
        "wiki",
        "nb_modifications",
        F.round(moyenne, 3).alias("moyenne_historique"),
        ecart.alias("ecart_pct"),
        F.when(assez_de_jours, REFERENCE_JOUR_SEMAINE)
        .otherwise(REFERENCE_TOUTES_JOURNEES)
        .alias("reference"),
        nb_jours.cast("int").alias("nb_jours_historique"),
    )


# --- Indicateur 5 --------------------------------------------------------------------------------


def pages_a_enrichir(pages: DataFrame) -> DataFrame:
    """Parmi les lignes de l'indicateur 3, garde les pages les plus modifiées de chaque lot.

    pages : window, wiki, title, nb_modifications (fenêtres de 15 min, pas d'une minute).
    Une ligne d'un lot en mode update porte le compte complet de la fenêtre pour la page :
    on peut donc la classer et l'enrichir sans attendre. Une page qui n'a pas bougé pendant
    le lot garde dans Elasticsearch la ligne écrite par un lot précédent.
    Ajoute `titre_cle`, le titre au format de la référence.
    """
    rang = Window.partitionBy("window", "wiki").orderBy(F.desc("nb_modifications"), F.asc("title"))
    return (
        pages.where(F.col("nb_modifications") >= SEUIL_MODIFICATIONS_IND5)
        .withColumn("rang", F.row_number().over(rang))
        .where(F.col("rang") <= PAGES_PAR_FENETRE)
        .drop("rang")
        .withColumn("titre_cle", cle_titre("title"))
    )


def croiser_ind5(selection: DataFrame, vues: DataFrame) -> DataFrame:
    """Ajoute à chaque page les vues moyennes par jour de l'historique.

    selection : sortie de pages_a_enrichir.
    vues      : lake.gold.ref_vues_pages, déjà limitée aux titres de la sélection (wiki, titre,
                nb_jours, vues_moyennes_jour).
    Jointure externe : une page absente de l'historique (sujet apparu récemment) est gardée,
    avec des vues nulles. C'est la réponse à la question métier 2 (article déjà très lu ou
    nouveau sujet).

    Sortie : window, wiki, titre, nb_modifications, vues_moyennes_jour, nb_jours_historique.
    """
    historique = vues.select(
        "wiki",
        F.col("titre").alias("titre_cle"),
        "vues_moyennes_jour",
        F.col("nb_jours").alias("nb_jours_historique"),
    )
    return selection.join(historique, ["wiki", "titre_cle"], "left").select(
        "window",
        "wiki",
        F.col("title").alias("titre"),
        "nb_modifications",
        F.round("vues_moyennes_jour", 1).alias("vues_moyennes_jour"),
        "nb_jours_historique",
    )


# --- Indicateur 6 --------------------------------------------------------------------------------


def croiser_ind6(modifications_heure: DataFrame, vues_horaires: DataFrame) -> DataFrame:
    """Intensité éditoriale : modifications de la dernière heure pour 100 000 vues historiques.

    modifications_heure : window (1 heure, pas d'une minute), wiki, nb_modifications.
    vues_horaires       : lake.gold.ref_vues_horaires (wiki, heure, nb_jours, vues_moyennes_heure).
    « La même heure » = l'heure du jour de la dernière minute couverte par la fenêtre
    (fenêtre 10:05 → 11:05 : dernière minute 11:04, heure 11).

    Sortie : window, wiki, nb_modifications, vues_historiques_heure, modifs_pour_100k_vues,
    nb_jours_historique.
    """
    avec_heure = modifications_heure.withColumn(
        "heure", F.hour(F.col("window.end") - F.expr("INTERVAL 1 MINUTE"))
    )
    joint = avec_heure.join(vues_horaires, ["wiki", "heure"], "inner").where(F.col("vues_moyennes_heure") > 0)
    return joint.select(
        "window",
        "wiki",
        "nb_modifications",
        F.round("vues_moyennes_heure", 1).alias("vues_historiques_heure"),
        F.round(F.col("nb_modifications") / F.col("vues_moyennes_heure") * POUR_VUES, 2).alias(
            "modifs_pour_100k_vues"
        ),
        F.col("nb_jours").alias("nb_jours_historique"),
    )
