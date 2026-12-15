"""lake.bronze.recentchange → silver + quarantaine pour une date (#16) : spark-submit … --date AAAA-MM-JJ.

Ne jamais afficher de ligne bronze (pseudonymes et IP en clair).
"""

from __future__ import annotations

from datetime import timedelta

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common.config import WIKIS_SUIVIS, charger_config, sel_pseudonymisation
from common.logs import get_logger
from common.pseudonymize import pseudonymiser
from common.spark import creer_spark
from spark.batch.bronze import lire_date

SCHEMA = (
    "meta STRUCT<id: STRING>, wiki STRING, type STRING, namespace INT, title STRING, "
    "bot BOOLEAN, timestamp BIGINT, user STRING"
)
COLONNES_SILVER = ["ts", "wiki", "type", "namespace", "title", "bot", "user_hash", "meta_id"]
# Pas de ligne brute en quarantaine : elle contiendrait le pseudonyme.
COLONNES_QUARANTAINE = ["meta_id", "ts", "motif_rejet"]


def classer(df: DataFrame) -> DataFrame:
    """Parse (json, ts bronze) et ajoute suivi, motif_rejet, user_hash. Ni json ni user en sortie.

    ts devient l'heure de l'événement ; à défaut (illisible), celle du fichier bronze.
    title n'est gardé que pour les articles (namespace 0) : les pages utilisateur et de
    discussion portent le pseudonyme ou l'IP dans leur titre.
    """
    hacher = F.udf(pseudonymiser, "string")
    df = df.select(F.from_json("json", SCHEMA).alias("e"), F.col("ts").alias("ts_fichier")).select(
        F.col("e.meta.id").alias("meta_id"),
        F.coalesce(F.timestamp_seconds("e.timestamp"), F.col("ts_fichier")).alias("ts"),
        F.col("e.timestamp").isNull().alias("sans_heure"),
        F.col("e.wiki").alias("wiki"),
        F.col("e.type").alias("type"),
        F.col("e.namespace").alias("namespace"),
        F.when(F.col("e.namespace") == 0, F.col("e.title")).alias("title"),
        F.col("e.bot").alias("bot"),
        hacher("e.user").alias("user_hash"),
    )
    # Sans wiki (JSON illisible compris), on ne peut pas filtrer : la ligne va en quarantaine.
    suivi = F.col("wiki").isNull() | F.col("wiki").isin(*WIKIS_SUIVIS)
    manque = F.col("meta_id").isNull() | F.col("wiki").isNull() | F.col("type").isNull()
    df = df.withColumn("suivi", suivi).withColumn(
        "motif_rejet", F.when(suivi & (manque | F.col("sans_heure")), "champ_obligatoire_absent")
    )
    # Doublon : même meta.id (EventStreams peut renvoyer un événement après une reconnexion).
    fenetre = Window.partitionBy("meta_id", "suivi", F.col("motif_rejet").isNull()).orderBy("ts")
    doublon = F.col("suivi") & F.col("motif_rejet").isNull() & (F.row_number().over(fenetre) > 1)
    return df.withColumn("motif_rejet", F.when(doublon, "doublon").otherwise(F.col("motif_rejet"))).drop(
        "sans_heure"
    )


def main() -> None:
    jour = lire_date()
    cfg = charger_config()
    log = get_logger("silver_recentchange")
    sel_pseudonymisation()  # échoue tout de suite si PSEUDO_SALT manque
    spark = creer_spark("silver_recentchange", cfg=cfg)

    bronze = spark.table(cfg.table("bronze", "recentchange"))
    if bronze.where(F.to_date("ts") == F.lit(jour)).isEmpty():
        raise RuntimeError(f"Aucune ligne bronze pour le {jour} : lancer d'abord load_bronze_recentchange")

    # Un événement en retard est rangé dans le fichier du lendemain : on lit J et J+1.
    lendemain = jour + timedelta(days=1)
    sources = bronze.where(F.to_date("ts").isin(jour, lendemain))
    du_jour = F.to_date("ts") == F.lit(jour)
    classe = classer(sources).where(du_jour).persist(StorageLevel.DISK_ONLY)
    total = classe.count()

    valide = F.col("suivi") & F.col("motif_rejet").isNull()
    silver = cfg.table("silver", "recentchange")
    quarantaine = cfg.table("quarantine", "recentchange")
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
