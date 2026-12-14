"""lake.bronze.pageviews → silver + quarantaine pour une date (#15) : spark-submit … --date AAAA-MM-JJ."""

from __future__ import annotations

from datetime import datetime, time, timedelta

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common.config import WIKIS_SUIVIS, charger_config
from common.logs import get_logger
from common.spark import creer_spark
from spark.batch.bronze import lire_date

# « fr » = site bureau, « fr.m » = site mobile. Les applications mobiles ne sont pas isolées dans
# ces fichiers : https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Traffic/Pageviews
CODE_SUIVI = rf"(?i)^({'|'.join(w.removesuffix('wiki') for w in WIKIS_SUIVIS)})(\.m)?$"

COLONNES_SILVER = ["ts", "wiki", "acces", "page_title", "count_views", "total_response_size"]
COLONNES_QUARANTAINE = ["ligne", "ts", "motif_rejet"]


def classer(df: DataFrame) -> DataFrame:
    """Parse « code titre vues taille » et ajoute suivi, motif_rejet et les colonnes typées.

    suivi = faux : autre langue ou autre projet, la ligne est seulement comptée.
    motif_rejet non nul : la ligne (suivie) va en quarantaine.
    """
    champs = F.split("ligne", " ")
    code = F.get(champs, 0)
    df = df.select(
        "ligne",
        "ts",
        F.coalesce(code.rlike(CODE_SUIVI), F.lit(False)).alias("suivi"),
        F.size(champs).alias("nb_champs"),
        code.alias("code"),
        F.concat(F.lower(F.split(code, r"\.").getItem(0)), F.lit("wiki")).alias("wiki"),
        F.when(F.lower(code).endswith(".m"), "mobile-web").otherwise("desktop").alias("acces"),
        F.get(champs, 1).alias("page_title"),
        F.get(champs, 2).try_cast("bigint").alias("count_views"),
        F.get(champs, 3).try_cast("bigint").alias("total_response_size"),
    )
    nombre_valide = (F.col("count_views") >= 0) & (F.col("total_response_size") >= 0)
    motif = (
        F.when(F.col("nb_champs") != 4, "nombre_de_champs")
        .when(F.col("page_title") == "", "titre_vide")
        .when(~F.coalesce(nombre_valide, F.lit(False)), "nombre_invalide")
    )
    df = df.withColumn("motif_rejet", F.when(F.col("suivi"), motif))
    # Doublon : même heure, même code et même titre parmi les lignes valides. La première est gardée.
    fenetre = Window.partitionBy(
        "ts", "code", "page_title", "suivi", F.col("motif_rejet").isNull()
    ).orderBy("ligne")
    doublon = F.col("suivi") & F.col("motif_rejet").isNull() & (F.row_number().over(fenetre) > 1)
    return df.withColumn("motif_rejet", F.when(doublon, "doublon").otherwise(F.col("motif_rejet")))


def main() -> None:
    jour = lire_date()
    cfg = charger_config()
    log = get_logger("silver_pageviews")
    spark = creer_spark("silver_pageviews", cfg=cfg)

    debut = datetime.combine(jour, time())
    du_jour = (F.col("ts") >= F.lit(debut)) & (F.col("ts") < F.lit(debut + timedelta(days=1)))
    bronze = spark.table(cfg.table("bronze", "pageviews")).where(du_jour)
    total = bronze.count()
    if total == 0:
        raise RuntimeError(f"Aucune ligne bronze pour le {jour} : lancer d'abord load_bronze_pageviews")

    # Calculé une fois pour les deux écritures et le comptage (le tri des doublons coûte cher).
    classe = classer(bronze).persist(StorageLevel.DISK_ONLY)
    valide = F.col("suivi") & F.col("motif_rejet").isNull()
    silver = cfg.table("silver", "pageviews")
    quarantaine = cfg.table("quarantine", "pageviews")
    # overwrite(du_jour) vide aussi la partition quand il n'y a plus rien à écrire (relance).
    classe.where(valide).select(COLONNES_SILVER).writeTo(silver).overwrite(du_jour)
    rejets = classe.where(F.col("motif_rejet").isNotNull())
    rejets.select(COLONNES_QUARANTAINE).writeTo(quarantaine).overwrite(du_jour)

    gardees = spark.table(silver).where(du_jour).count()
    rejetees = spark.table(quarantaine).where(du_jour).count()
    filtrees = classe.where(~F.col("suivi")).count()
    bilan = f"bronze={total} silver={gardees} quarantaine={rejetees} filtrees={filtrees}"
    if total != gardees + rejetees + filtrees:
        raise RuntimeError(f"Contrôle en échec pour le {jour} : {bilan}")
    log.info("%s : %s", jour, bilan)
    spark.stop()


if __name__ == "__main__":
    main()
