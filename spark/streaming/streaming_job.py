"""Job Spark Structured Streaming : indicateurs temps réel de WikiPulse.

Lit le topic Kafka `wiki.recentchange` (clé = nom du wiki) et calcule
des indicateurs sur des fenêtres temporelles.

Indicateur 1 : nombre de modifications par minute et par wiki
(fenêtre fixe d'une minute).
"""
import os

from pyspark.sql import SparkSession, functions as F, types as T

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = "wiki.recentchange"
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "checkpoints")

# Champs de l'événement recentchange utilisés par les indicateurs.
SCHEMA = T.StructType([
    T.StructField("type", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("wiki", T.StringType()),
    T.StructField("bot", T.BooleanType()),
    T.StructField("timestamp", T.LongType()),  # secondes Unix
])


def lire_evenements(spark):
    """Lit Kafka et renvoie les modifications d'articles (edit, new)."""
    brut = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )
    return (
        brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .filter(F.col("type").isin("edit", "new"))
        # event time : l'heure de la modification sur le wiki, pas celle de Spark
        .withColumn("event_time", F.col("timestamp").cast("timestamp"))
        # on attend les événements en retard jusqu'à 10 minutes
        .withWatermark("event_time", "10 minutes")
    )


def modifications_par_minute(evenements):
    """Indicateur 1 : modifications par minute et par wiki (fenêtre fixe)."""
    return evenements.groupBy(F.window("event_time", "1 minute"), "wiki").count()


def main():
    spark = SparkSession.builder.appName("wikipulse-streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    evenements = lire_evenements(spark)
    ind1 = modifications_par_minute(evenements)

    requete = (
        ind1.writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/ind1")
        .start()
    )
    requete.awaitTermination()


if __name__ == "__main__":
    main()