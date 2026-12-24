"""Tables de référence historiques des indicateurs croisés (#23) : spark-submit … --date AAAA-MM-JJ.

Trois références pré-agrégées en gold, petites par rapport aux données sources, relues par le
job streaming à chaque micro-lot (spark/streaming/croises.py) :

  lake.gold.ref_modifs_horaires  indicateur 4 : modifications par minute selon wiki, jour de
                                 semaine et heure, depuis l'archive du flux (silver.recentchange)
  lake.gold.ref_vues_pages       indicateur 5 : vues moyennes par jour de chaque page,
                                 depuis gold.fait_consultation
  lake.gold.ref_vues_horaires    indicateur 6 : vues moyennes d'un wiki pendant une heure du jour

`--refs modifs|vues|toutes` limite aux références demandées.
`--date` est le dernier jour inclus dans l'historique (le {{ ds }} d'Airflow). Idempotence : chaque
table est entièrement réécrite, une relance donne le même résultat.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.config import WIKIS_SUIVIS, charger_config
from common.logs import get_logger
from common.spark import creer_spark
from spark.streaming.croises import cle_titre_pageviews

# Une heure d'archive compte comme « jour couvert » si le flux y a produit des événements pendant
# au moins ce nombre de minutes. Sans ce seuil, le premier jour de collecte (démarré à 14 h 35) ou une
# coupure compterait comme une heure complète et ferait baisser la moyenne.
MINUTES_COUVERTES_MIN = 45


def reference_modifs_horaires(silver: DataFrame) -> DataFrame:
    """Modifications par minute selon (wiki, jour de semaine, heure), avec le nombre de jours utilisés.

    silver : lake.silver.recentchange (ts, wiki, type…).
    On compte les types `edit` et `new`, comme l'indicateur 1. La moyenne divise par le nombre de
    jours d'archive qui couvrent l'heure (et non par le nombre de jours où le wiki a eu une
    modification) : une heure sans modification sur un petit wiki compte pour zéro.
    """
    spark = silver.sparkSession
    s = silver.where(F.col("wiki").isin(*WIKIS_SUIVIS)).select(
        "wiki",
        "type",
        F.to_date("ts").alias("jour"),
        F.hour("ts").alias("heure"),
        F.date_trunc("minute", "ts").alias("minute"),
    )
    couvertes = (
        s.groupBy("jour", "heure")
        .agg(F.countDistinct("minute").alias("minutes"))
        .where(F.col("minutes") >= MINUTES_COUVERTES_MIN)
        .select("jour", "heure", (F.weekday("jour") + 1).alias("jour_semaine"))  # 1 = lundi
    )
    modifications = s.where(F.col("type").isin("edit", "new")).groupBy("wiki", "jour", "heure").count()
    wikis = spark.createDataFrame([(w,) for w in WIKIS_SUIVIS], "wiki string")
    grille = (
        couvertes.crossJoin(wikis)
        .join(modifications, ["wiki", "jour", "heure"], "left")
        .withColumn("n", F.coalesce(F.col("count"), F.lit(0)))
    )
    par_jour_semaine = grille.groupBy("wiki", "jour_semaine", "heure").agg(
        F.count("*").alias("nb_jours_jour_semaine"), F.sum("n").alias("total_jour_semaine")
    )
    toutes_journees = grille.groupBy("wiki", "heure").agg(
        F.count("*").alias("nb_jours_total"), F.sum("n").alias("total")
    )
    # Une ligne pour les 7 jours dès que l'heure est couverte un jour quelconque : sans elle, un jour
    # de semaine absent de l'archive n'aurait pas de repli « tous jours confondus ».
    semaine = spark.range(1, 8).select(F.col("id").cast("int").alias("jour_semaine"))
    complet = toutes_journees.crossJoin(semaine).join(
        par_jour_semaine, ["wiki", "heure", "jour_semaine"], "left"
    )
    return complet.select(
        "wiki",
        F.col("jour_semaine").cast("int"),
        F.col("heure").cast("int"),
        F.coalesce("nb_jours_jour_semaine", F.lit(0)).cast("int").alias("nb_jours_jour_semaine"),
        F.round(F.col("total_jour_semaine") / (60 * F.col("nb_jours_jour_semaine")), 4).alias(
            "moyenne_jour_semaine"
        ),
        F.col("nb_jours_total").cast("int"),
        F.round(F.col("total") / (60 * F.col("nb_jours_total")), 4).alias("moyenne_toutes_journees"),
    )


def reference_vues_pages(fait: DataFrame, dim_page: DataFrame) -> DataFrame:
    """Vues moyennes par jour de chaque page (wiki, titre normalisé).

    fait     : gold.fait_consultation (ts, id_page, count_views…).
    dim_page : gold.dim_page (id_page, wiki, titre).
    Deux titres Pageviews qui donnent le même titre après décodage (« Café » et « Caf%C3%A9 »)
    sont additionnés.
    """
    nb_jours = fait.agg(F.countDistinct(F.to_date("ts")).alias("nb_jours"))
    par_page = fait.groupBy("id_page").agg(F.sum("count_views").alias("vues"))
    normalise = par_page.join(dim_page.select("id_page", "wiki", "titre"), "id_page").select(
        "wiki", cle_titre_pageviews("titre").alias("titre"), "vues"
    )
    return (
        normalise.groupBy("wiki", "titre")
        .agg(F.sum("vues").alias("vues_totales"))
        .crossJoin(nb_jours)
        .select(
            "wiki",
            "titre",
            F.col("vues_totales").cast("bigint"),
            F.col("nb_jours").cast("int"),
            F.round(F.col("vues_totales") / F.col("nb_jours"), 2).alias("vues_moyennes_jour"),
        )
    )


def reference_vues_horaires(fait: DataFrame, dim_wiki: DataFrame) -> DataFrame:
    """Vues moyennes d'un wiki pendant une heure du jour (heure UTC), tous accès et pages confondus."""
    par_heure = fait.groupBy("ts", "id_wiki").agg(F.sum("count_views").alias("vues"))
    par_heure_du_jour = par_heure.groupBy("id_wiki", F.hour("ts").alias("heure")).agg(
        F.countDistinct(F.to_date("ts")).alias("nb_jours"), F.sum("vues").alias("total")
    )
    return par_heure_du_jour.join(dim_wiki.select("id_wiki", "wiki"), "id_wiki").select(
        "wiki",
        F.col("heure").cast("int"),
        F.col("nb_jours").cast("int"),
        F.round(F.col("total") / F.col("nb_jours"), 1).alias("vues_moyennes_heure"),
    )


def lire_arguments(argv=None):
    """--date AAAA-MM-JJ (obligatoire) ; --refs modifs|vues|toutes (défaut : toutes).

    `modifs` ne lit que l'archive du flux : utile tant que le schéma en étoile gold n'est pas chargé.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="AAAA-MM-JJ")
    parser.add_argument("--refs", choices=("modifs", "vues", "toutes"), default="toutes")
    return parser.parse_args(argv)


def main() -> None:
    args = lire_arguments()
    jour = args.date
    cfg = charger_config()
    log = get_logger("references_historiques")
    spark = creer_spark("references_historiques", cfg=cfg)
    fin = F.lit(datetime.combine(jour, time()) + timedelta(days=1))  # le jour demandé est inclus

    def lire(zone, nom):
        return spark.table(cfg.table(zone, nom))

    def flux():
        return lire("silver", "recentchange").where(F.col("ts") < fin)

    def faits():
        return lire("gold", "fait_consultation").where(F.col("ts") < fin)

    # (nom, famille, source, construction) : les tables ne sont lues que pour les références demandées.
    travaux = [
        ("ref_modifs_horaires", "modifs", flux, lambda: reference_modifs_horaires(flux())),
        ("ref_vues_pages", "vues", faits, lambda: reference_vues_pages(faits(), lire("gold", "dim_page"))),
        (
            "ref_vues_horaires",
            "vues",
            faits,
            lambda: reference_vues_horaires(faits(), lire("gold", "dim_wiki")),
        ),
    ]
    for nom, famille, source, construire in travaux:
        if args.refs not in ("toutes", famille):
            continue
        if source().isEmpty():
            raise RuntimeError(f"{nom} : aucune donnée source jusqu'au {jour} (archive du flux ou gold vide)")
        table = cfg.table("gold", nom)
        construire().writeTo(table).overwrite(F.lit(True))
        log.info("%s jusqu'au %s : %d lignes", table, jour, spark.table(table).count())
    spark.stop()


if __name__ == "__main__":
    main()
