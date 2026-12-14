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


def ajouter_ts(df: DataFrame, jour: date, motif: str, fin_de_periode: bool = False) -> DataFrame:
    """Ajoute ts = début de l'heure couverte, lu dans le chemin (colonne « chemin », retirée ensuite).

    Flux : le motif capture HH, heure de début, appliquée au jour demandé.
    Pageviews (fin_de_periode) : le motif capture AAAAMMJJ-HH, qui marque la FIN de l'heure
    (https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Traffic/Pageviews).
    Un nom de fichier sans heure, ou hors du jour demandé, fait échouer le job.
    """
    lu = F.regexp_extract("chemin", motif, 1)
    if fin_de_periode:
        debut = F.to_timestamp(lu, "yyyyMMdd-HH") - F.expr("INTERVAL 1 HOUR")
        # Sans ce contrôle, un fichier mal rangé écraserait la partition d'un autre jour.
        erreur = F.concat(F.lit(f"Fichier hors du {jour} : "), F.col("chemin"))
        ts = F.when(F.to_date(debut) == F.lit(jour), debut).otherwise(F.raise_error(erreur))
    else:
        ts = F.to_timestamp(F.concat(F.lit(f"{jour.isoformat()} "), lu), "yyyy-MM-dd HH")
    return df.withColumn("ts", ts).drop("chemin")


def charger(source: str, colonne: str, fichiers: str, motif: str, fin_de_periode: bool = False):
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
    ajouter_ts(brut, jour, motif, fin_de_periode).writeTo(table).overwritePartitions()
    total = spark.table(table).where(F.to_date("ts") == F.lit(jour)).count()
    log.info("%s : %d lignes pour le %s", table, total, jour)
    return spark
