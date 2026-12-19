"""lake.silver.pageviews → schéma en étoile gold pour une date (#17) : spark-submit … --date AAAA-MM-JJ.

Les clés des dimensions sont le hash xxhash64 de la valeur naturelle : une relance redonne les mêmes
clés, sans séquence à gérer, et le fait s'écrit sans jointure.
Idempotence : le fait est réécrit pour le jour ; les dimensions n'ajoutent que les lignes absentes.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common.config import WIKIS_SUIVIS, charger_config
from common.logs import get_logger
from common.spark import creer_spark
from spark.batch.bronze import lire_date

# Libellés des wikis suivis (dim_wiki).
LANGUES = {
    "frwiki": ("fr", "Français"),
    "enwiki": ("en", "Anglais"),
    "eswiki": ("es", "Espagnol"),
    "dewiki": ("de", "Allemand"),
    "arwiki": ("ar", "Arabe"),
    "ptwiki": ("pt", "Portugais"),
    "wowiki": ("wo", "Wolof"),
}
ACCES = ("desktop", "mobile-web")


def cle_wiki(wiki: str = "wiki"):
    return F.xxhash64(F.col(wiki))


def cle_acces(acces: str = "acces"):
    return F.xxhash64(F.col(acces))


def cle_page(wiki: str = "wiki", titre: str = "page_title"):
    # Le séparateur évite que ("a", "bc") et ("ab", "c") donnent la même clé.
    return F.xxhash64(F.col(wiki), F.lit("|"), F.col(titre))


def dim_wiki(spark: SparkSession) -> DataFrame:
    lignes = [(w, *LANGUES[w]) for w in WIKIS_SUIVIS]
    df = spark.createDataFrame(lignes, "wiki string, langue string, nom string")
    return df.select(cle_wiki().alias("id_wiki"), "wiki", "langue", "nom")


def dim_acces(spark: SparkSession) -> DataFrame:
    df = spark.createDataFrame([(a,) for a in ACCES], "acces string")
    return df.select(cle_acces().alias("id_acces"), "acces")


def dim_temps(spark: SparkSession, jour: date) -> DataFrame:
    """Les 24 heures du jour."""
    debut = datetime.combine(jour, time())
    heures = [(debut + timedelta(hours=h),) for h in range(24)]
    df = spark.createDataFrame(heures, "ts timestamp")
    return df.select(
        "ts",
        F.to_date("ts").alias("date"),
        F.year("ts").alias("annee"),
        F.month("ts").alias("mois"),
        F.dayofmonth("ts").alias("jour"),
        F.hour("ts").alias("heure"),
        (F.weekday("ts") + 1).alias("jour_semaine"),  # 1 = lundi … 7 = dimanche
        (F.weekday("ts") >= 5).alias("est_weekend"),
    )


def dim_page(silver: DataFrame) -> DataFrame:
    pages = silver.select("wiki", "page_title").distinct()
    return pages.select(cle_page().alias("id_page"), "wiki", F.col("page_title").alias("titre"))


def fait_consultation(silver: DataFrame) -> DataFrame:
    return silver.select(
        "ts",
        cle_wiki().alias("id_wiki"),
        cle_page().alias("id_page"),
        cle_acces().alias("id_acces"),
        "count_views",
        "total_response_size",
    )


def top_pages(silver: DataFrame, n: int = 100) -> DataFrame:
    """Les n pages les plus vues de chaque wiki et de chaque jour, tous accès additionnés."""
    cles = [F.to_date("ts").alias("date"), "wiki", F.col("page_title").alias("titre")]
    par_page = silver.groupBy(*cles).agg(F.sum("count_views").alias("vues"))
    # Départage par titre : sans lui, les pages à égalité changent d'une exécution à l'autre.
    rang = F.row_number().over(Window.partitionBy("date", "wiki").orderBy(F.desc("vues"), "titre"))
    return par_page.withColumn("r", rang).where(F.col("r") <= n).drop("r")


def ajouter_nouvelles(df: DataFrame, table: str, cle: str) -> None:
    """Ajoute à la dimension les lignes dont la clé n'y est pas encore (relance sans doublon)."""
    existantes = df.sparkSession.table(table).select(cle)
    df.join(existantes, cle, "left_anti").writeTo(table).append()


def main() -> None:
    jour = lire_date()
    cfg = charger_config()
    log = get_logger("silver_to_gold")
    spark = creer_spark("silver_to_gold", cfg=cfg)

    debut = datetime.combine(jour, time())
    du_jour = (F.col("ts") >= F.lit(debut)) & (F.col("ts") < F.lit(debut + timedelta(days=1)))
    silver = spark.table(cfg.table("silver", "pageviews")).where(du_jour)
    total = silver.count()
    if total == 0:
        raise RuntimeError(f"Aucune ligne silver pour le {jour} : lancer d'abord silver_pageviews")

    t = {nom: cfg.table("gold", nom) for nom in ("dim_temps", "dim_wiki", "dim_page", "dim_acces")}
    ajouter_nouvelles(dim_wiki(spark), t["dim_wiki"], "id_wiki")
    ajouter_nouvelles(dim_acces(spark), t["dim_acces"], "id_acces")
    ajouter_nouvelles(dim_temps(spark, jour), t["dim_temps"], "ts")
    ajouter_nouvelles(dim_page(silver), t["dim_page"], "id_page")

    fait = cfg.table("gold", "fait_consultation")
    fait_consultation(silver).writeTo(fait).overwrite(du_jour)
    top = cfg.table("gold", "top_pages_jour")
    top_pages(silver).writeTo(top).overwrite(F.col("date") == F.lit(jour))

    ecrites = spark.table(fait).where(du_jour).count()
    if ecrites != total:
        raise RuntimeError(f"Contrôle en échec pour le {jour} : silver={total} gold={ecrites}")
    log.info("%s : silver=%s gold=%s", jour, total, ecrites)
    spark.stop()


if __name__ == "__main__":
    main()
