"""Création d'une SparkSession configurée pour le lakehouse (Iceberg + catalogue REST).

Usage dans un job :

    from common.spark import creer_spark
    spark = creer_spark("bronze_vers_silver_pageviews")
    spark.table(cfg.table("bronze", "pageviews"))

Les versions sont figées ici et doivent correspondre à l'image Spark (infra/spark, #5).
"""

from __future__ import annotations

import os

from common.config import Config, charger_config

SPARK_VERSION = "4.1.4"
ICEBERG_VERSION = "1.12.0"
ICEBERG_RUNTIME = f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{ICEBERG_VERSION}"


def telecharger_jars() -> bool:
    """Vrai si SPARK_TELECHARGER_JARS demande le téléchargement des jars Iceberg."""
    return os.environ.get("SPARK_TELECHARGER_JARS", "").strip().lower() in {"1", "true", "oui"}


def options_iceberg(cfg: Config) -> dict[str, str]:
    """Options Spark du catalogue Iceberg REST (séparées pour être testables sans Spark)."""
    cat = f"spark.sql.catalog.{cfg.iceberg_catalog}"
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        cat: "org.apache.iceberg.spark.SparkCatalog",
        f"{cat}.type": "rest",
        f"{cat}.uri": cfg.iceberg_rest_uri,
        f"{cat}.warehouse": cfg.iceberg_warehouse,
        "spark.sql.defaultCatalog": cfg.iceberg_catalog,
        "spark.sql.session.timeZone": "UTC",
    }


def creer_spark(
    nom_appli: str,
    *,
    iceberg: bool = True,
    master: str | None = None,
    cfg: Config | None = None,
    conf: dict[str, str] | None = None,
):
    """SparkSession pour un job WikiPulse.

    - iceberg=False : session simple, sans catalogue (tests unitaires, essais locaux).
    - conf : options Spark supplémentaires (par exemple les plafonds de ressources d'un job streaming
      qui doit cohabiter avec un autre sur le worker).
    - master : par défaut celui de la configuration (cluster Docker) ; "local[*]" pour un essai.
    - Avec GROUPE (serveur DataPulse, #95) : le master et le catalogue lake viennent du serveur.
    - Les jars Iceberg sont fournis par l'image Spark. Hors de cette image (essai local avec
      Iceberg), définir SPARK_TELECHARGER_JARS=1 pour les télécharger via spark.jars.packages
      (nécessite Internet) ; sinon aucun téléchargement n'est tenté.
    """
    from pyspark.sql import SparkSession  # import tardif : common reste utilisable sans pyspark

    cfg = cfg or charger_config()
    serveur = bool(cfg.groupe)
    builder = SparkSession.builder.appName(f"{cfg.groupe or 'wikipulse'}-{nom_appli}").config(
        "spark.sql.session.timeZone", "UTC"
    )
    # Sur le serveur DataPulse, spark-submit fixe déjà le master (local[1] pour le streaming, cluster
    # partagé pour le batch) : on ne le remplace que si l'appelant en demande un explicitement.
    if master or not serveur:
        builder = builder.master(master or cfg.spark_master)
    # Le serveur fournit aussi le catalogue lake : le redéfinir le pointerait vers notre catalogue REST.
    if iceberg and not serveur:
        if telecharger_jars():
            builder = builder.config("spark.jars.packages", ICEBERG_RUNTIME)
        for cle, valeur in options_iceberg(cfg).items():
            builder = builder.config(cle, valeur)
    for cle, valeur in (conf or {}).items():
        builder = builder.config(cle, valeur)
    return builder.getOrCreate()
