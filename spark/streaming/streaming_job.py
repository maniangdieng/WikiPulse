"""Job Spark Structured Streaming : indicateurs temps réel de WikiPulse.

Lit le topic Kafka `wiki.recentchange` (clé = nom du wiki) et calcule
des indicateurs sur des fenêtres temporelles.

Indicateur 1 : nombre de modifications par minute et par wiki
(fenêtre fixe d'une minute).
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.config import TOPIC_RECENTCHANGE, charger_config

# Champs de l'événement recentchange utilisés par les indicateurs.
SCHEMA = T.StructType(
    [
        T.StructField("type", T.StringType()),
        T.StructField("title", T.StringType()),
        T.StructField("wiki", T.StringType()),
        T.StructField("bot", T.BooleanType()),
        T.StructField("timestamp", T.LongType()),  # secondes Unix
    ]
)


def lire_evenements(spark, cfg):
    """Lit le topic Kafka et renvoie les modifications de pages (edit, new)."""
    brut = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", TOPIC_RECENTCHANGE)
        .option("startingOffsets", "latest")
        .load()
    )
    return parser_evenements(brut)


def parser_evenements(brut):
    """Transforme les messages Kafka (colonne `value`) en modifications de pages."""
    return (
        brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .filter(F.col("type").isin("edit", "new"))
        # event time : l'heure de la modification sur le wiki, pas celle de Spark
        .withColumn("event_time", F.timestamp_seconds("timestamp"))
        # on attend les événements en retard jusqu'à 10 minutes
        .withWatermark("event_time", "10 minutes")
    )


def modifications_par_minute(evenements):
    """Indicateur 1 : modifications par minute et par wiki (fenêtre fixe)."""
    return (
        evenements.groupBy(F.window("event_time", "1 minute"), "wiki")
        .count()
        .withColumnRenamed("count", "nb_modifications")
    )


def main():
    cfg = charger_config()
    spark = (
        SparkSession.builder.appName("wikipulse-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    evenements = lire_evenements(spark, cfg)
    ind1 = modifications_par_minute(evenements)

    # Le checkpoint est sur HDFS : on peut redémarrer le job sans perte ni doublon
    checkpoint = cfg.uri_hdfs(cfg.chemin_checkpoint("streaming_ind1"))

    requete = (
        ind1.writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", checkpoint)
        .start()
    )
    requete.awaitTermination()


if __name__ == "__main__":
    main()
