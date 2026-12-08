"""Job Spark Structured Streaming : indicateurs temps réel de WikiPulse.

Lit le topic Kafka `wiki.recentchange` (clé = nom du wiki) et calcule
des indicateurs sur des fenêtres temporelles.

Indicateur 1 : modifications par minute et par wiki (fenêtre fixe d'une minute).
Indicateur 2 : part de robots et d'humains par wiki (fenêtre fixe de 5 minutes).
Indicateur 3 : pages les plus modifiées sur 15 minutes (fenêtre glissante,
               pas d'une minute).
"""
import os

from pyspark.sql import SparkSession, functions as F, types as T

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = "wiki.recentchange"
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "checkpoints")
INTERVALLE = "30 seconds"  # fréquence de calcul des micro-lots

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


def part_bots_humains(evenements):
    """Indicateur 2 : part de robots et d'humains par wiki (fenêtre de 5 min).

    Un événement dont le champ `bot` est absent est compté comme humain.
    """
    return (
        evenements.groupBy(F.window("event_time", "5 minutes"), "wiki")
        .agg(
            F.count("*").alias("nb_total"),
            F.sum(F.when(F.col("bot"), 1).otherwise(0)).alias("nb_bots"),
        )
        .withColumn("nb_humains", F.col("nb_total") - F.col("nb_bots"))
        .withColumn("part_bots", F.round(F.col("nb_bots") / F.col("nb_total"), 4))
    )


def modifications_par_page(evenements):
    """Indicateur 3 : modifications par page sur 15 min, fenêtre glissante d'1 min.

    On compte par (fenêtre, wiki, page). Le classement « top 10 » se fait à la
    lecture (Elasticsearch / Kibana) : en mode update, un lot ne contient que
    les lignes modifiées, un classement fait ici serait faux.
    """
    return evenements.groupBy(
        F.window("event_time", "15 minutes", "1 minute"), "wiki", "title"
    ).count()


def demarrer_console(indicateur, nom):
    """Lance une requête qui affiche l'indicateur en console (phase de test)."""
    return (
        indicateur.writeStream.queryName(nom)
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/{nom}")
        .trigger(processingTime=INTERVALLE)
        .start()
    )


def main():
    spark = (
        SparkSession.builder.appName("wikipulse-streaming")
        # Peu de partitions : 200 partitions d'état par requête (valeur par défaut)
        # sont trop lourdes pour le profil léger (2 CPU, 12 Go au total).
        .config(
            "spark.sql.shuffle.partitions",
            os.environ.get("SHUFFLE_PARTITIONS", "8"),
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    evenements = lire_evenements(spark)

    demarrer_console(modifications_par_minute(evenements), "ind1")
    demarrer_console(part_bots_humains(evenements), "ind2")
    demarrer_console(modifications_par_page(evenements), "ind3")

    spark.streams.awaitAnyTermination()
if __name__ == "__main__":
    main()