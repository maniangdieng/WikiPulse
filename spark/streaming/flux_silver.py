"""Job Structured Streaming : Kafka → lake.silver.recentchange (#14).

Archive du flux utilisée par l'indicateur 4 (historique « même heure, même jour de semaine »).
Kafka ne transporte que des événements pseudonymisés par le producteur (#13) : `user` n'existe
plus, seul `user_hash` est présent. Ce job ne hache donc rien : il type, filtre et dédoublonne
avec les mêmes règles que spark/batch/silver_recentchange.py (#16) :
  - seuls les 7 wikis suivis sont gardés ;
  - `title` n'est gardé que pour les articles (namespace 0), les autres titres portent un pseudonyme ;
  - un événement sans meta.id, wiki, type ou heure est écarté (compté dans le journal du lot) ;
  - doublon = même meta.id (EventStreams renvoie des événements après une reconnexion).

Pas de doublon, même après un redémarrage : le checkpoint HDFS reprend aux bons offsets, et
l'écriture est un MERGE sur meta_id (un lot rejoué n'ajoute rien). Cela vaut aussi quand le
silver batch (#16) a déjà écrit la même journée.

Lancement : spark-submit /opt/wikipulse/spark/streaming/flux_silver.py
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.config import TOPIC_RECENTCHANGE, WIKIS_SUIVIS, charger_config
from common.logs import get_logger
from common.spark import creer_spark
from common.verrous import ECRITURE_ICEBERG

# Un lot toutes les 5 min : un commit Iceberg par lot, donc 5 fois moins de petits fichiers et de
# snapshots qu'à 1 min, et un MERGE qui ralentit moins vite. Ce silver est un historique, pas une vue live.
INTERVALLE = "5 minutes"
SHUFFLE_PARTITIONS = 8  # figé par le checkpoint (voir docs/conventions.md)
NOM_JOB = "flux_silver"  # checkpoint : /checkpoints/flux_silver
# Le worker n'a que 1 Go d'exécuteurs : ce job et celui des indicateurs (#22) en prennent 512 Mo et
# 1 cœur chacun, sinon le second reste sans ressources.
RESSOURCES = {"spark.cores.max": "1", "spark.executor.memory": "512m"}

COLONNES_SILVER = ["ts", "wiki", "type", "namespace", "title", "bot", "user_hash", "meta_id"]

SCHEMA = T.StructType(
    [
        T.StructField("meta", T.StructType([T.StructField("id", T.StringType())])),
        T.StructField("wiki", T.StringType()),
        T.StructField("type", T.StringType()),
        T.StructField("namespace", T.IntegerType()),
        T.StructField("title", T.StringType()),
        T.StructField("bot", T.BooleanType()),
        T.StructField("timestamp", T.LongType()),  # secondes Unix
        T.StructField("user_hash", T.StringType()),
    ]
)


def nettoyer_evenements(brut: DataFrame) -> DataFrame:
    """Messages Kafka (colonne `value`) → lignes au format de lake.silver.recentchange.

    Les lignes invalides ne sont pas filtrées ici : `motif_rejet` les repère, pour pouvoir
    les compter. Les lignes d'un wiki non suivi sont simplement écartées.
    """
    e = brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")
    return e.select(
        F.timestamp_seconds("timestamp").alias("ts"),
        "wiki",
        "type",
        "namespace",
        F.when(F.col("namespace") == 0, F.col("title")).alias("title"),
        "bot",
        "user_hash",
        F.col("meta.id").alias("meta_id"),
    ).where(F.col("wiki").isin(*WIKIS_SUIVIS))


def separer_valides(evenements: DataFrame) -> DataFrame:
    """Garde les événements complets (meta_id, wiki, type, heure) et un seul par meta_id."""
    complet = (
        F.col("meta_id").isNotNull()
        & F.col("wiki").isNotNull()
        & F.col("type").isNotNull()
        & F.col("ts").isNotNull()
    )
    return evenements.where(complet).dropDuplicates(["meta_id"]).select(COLONNES_SILVER)


def requete_fusion(vue: str, table: str, ts_min, ts_max) -> str:
    """MERGE qui n'insère que les meta_id absents de la table.

    Les bornes sur ts limitent la lecture aux partitions (jours) du lot : un doublon a la
    même heure d'événement que l'original, donc il est dans cette plage.
    """
    return f"""
        MERGE INTO {table} t
        USING {vue} s
        ON t.meta_id = s.meta_id AND t.ts >= TIMESTAMP '{ts_min}' AND t.ts <= TIMESTAMP '{ts_max}'
        WHEN NOT MATCHED THEN INSERT *
    """  # noqa: S608 : table et bornes viennent du code, pas d'une saisie


def ecrire_lot(table: str, log):
    """Fabrique la fonction que Spark appelle à chaque micro-lot (foreachBatch)."""

    def ecrire(lot: DataFrame, numero_lot: int) -> None:
        recus = lot.count()
        valides = separer_valides(lot).persist()
        try:
            nb = valides.count()
            if nb:
                bornes = valides.agg(F.min("ts").alias("mini"), F.max("ts").alias("maxi")).first()
                vue = f"lot_flux_silver_{numero_lot}"
                valides.createOrReplaceTempView(vue)
                with ECRITURE_ICEBERG:
                    lot.sparkSession.sql(requete_fusion(vue, table, bornes["mini"], bornes["maxi"]))
            # Jamais de ligne dans le journal : elle contient un user_hash
            log.info("lot %d : %d événements suivis, %d valides fusionnés", numero_lot, recus, nb)
        finally:
            valides.unpersist()

    return ecrire


def demarrer_archive(spark, cfg, max_offsets: int | None = None):
    """Démarre l'archivage silver dans la session donnée et renvoie la requête.

    max_offsets : nombre maximal de messages Kafka par lot (utile avec peu de mémoire).
    """
    log = get_logger(NOM_JOB)
    lecture = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", TOPIC_RECENTCHANGE)
        # Premier lancement : tout ce que Kafka a gardé. Ensuite le checkpoint décide.
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
    )
    if max_offsets:
        lecture = lecture.option("maxOffsetsPerTrigger", max_offsets)
    brut = lecture.load()
    checkpoint = cfg.uri_hdfs(cfg.chemin_checkpoint(NOM_JOB))
    return (
        nettoyer_evenements(brut)
        .writeStream.queryName(NOM_JOB)
        .foreachBatch(ecrire_lot(cfg.table("silver", "recentchange"), log))
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=INTERVALLE)
        .start()
    )


def main() -> None:
    cfg = charger_config()
    spark = creer_spark(NOM_JOB, cfg=cfg, conf=RESSOURCES)
    spark.conf.set("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
    spark.sparkContext.setLogLevel("WARN")
    demarrer_archive(spark, cfg).awaitTermination()


if __name__ == "__main__":
    main()
