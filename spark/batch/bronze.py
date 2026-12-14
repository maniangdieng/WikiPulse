"""Chargement d'une journée de fichiers bruts HDFS dans une table Iceberg bronze (#12)."""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.config import charger_config
from common.logs import get_logger
from common.spark import creer_spark


def lire_date() -> date:
    """Date donnée par --date AAAA-MM-JJ (le {{ ds }} d'Airflow)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="AAAA-MM-JJ")
    return parser.parse_args().date


def ajouter_ts(df: DataFrame, jour: date, motif_heure: str) -> DataFrame:
    """Ajoute ts = jour demandé + heure lue dans le chemin (colonne « chemin », retirée ensuite).

    Un nom de fichier sans heure fait échouer le job (mode ANSI de Spark 4).
    """
    heure = F.regexp_extract("chemin", motif_heure, 1)
    ts = F.to_timestamp(F.concat(F.lit(f"{jour.isoformat()} "), heure), "yyyy-MM-dd HH")
    return df.withColumn("ts", ts).drop("chemin")


def charger(source: str, colonne: str, fichiers: str, motif_heure: str):
    """Réécrit la partition du jour demandé. Renvoie la session pour la suite éventuelle."""
    jour = lire_date()
    cfg = charger_config()
    log = get_logger(f"bronze_{source}")
    spark = creer_spark(f"bronze_{source}", cfg=cfg)
    dossier = cfg.uri_hdfs(cfg.chemin_bronze(source, jour))

    # Dossier absent : Spark lève PATH_NOT_FOUND.
    brut = (
        spark.read.option("pathGlobFilter", fichiers)
        .text(dossier)
        .select(F.col("value").alias(colonne), F.input_file_name().alias("chemin"))
    )
    if brut.isEmpty():
        raise RuntimeError(f"Aucune ligne dans {dossier} (fichiers attendus : {fichiers})")

    table = cfg.table("bronze", source)
    ajouter_ts(brut, jour, motif_heure).writeTo(table).overwritePartitions()
    total = spark.table(table).where(F.to_date("ts") == F.lit(jour)).count()
    log.info("%s : %d lignes pour le %s", table, total, jour)
    return spark
