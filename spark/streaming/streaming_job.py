"""Job Spark Structured Streaming : indicateurs temps réel de WikiPulse.

Lit le topic Kafka `wiki.recentchange` (clé = nom du wiki) et calcule
des indicateurs sur des fenêtres temporelles.

Indicateur 1 : modifications par minute et par wiki (fenêtre fixe d'une minute).
Indicateur 2 : part de robots et d'humains par wiki (fenêtre fixe de 5 minutes).
Indicateur 3 : pages les plus modifiées sur 15 minutes (fenêtre glissante,
               pas d'une minute).

Sortie : STREAMING_SORTIE=console (défaut, pour essayer) ou elasticsearch.
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.config import TOPIC_RECENTCHANGE, WIKIS_SUIVIS, charger_config
from serving.elastic import construire_actions, creer_client, envoyer

INTERVALLE = "30 seconds"  # fréquence de calcul des micro-lots

# Le checkpoint fige ce nombre au premier lancement : pour le changer,
# il faut supprimer les checkpoints sur HDFS (voir docs/conventions.md).
SHUFFLE_PARTITIONS = 8

# Format des dates envoyées à Elasticsearch (UTC).
FORMAT_DATE = "yyyy-MM-dd'T'HH:mm:ss'Z'"

# Champs de l'événement recentchange utilisés par les indicateurs.
SCHEMA = T.StructType(
    [
        T.StructField("type", T.StringType()),
        T.StructField("title", T.StringType()),
        T.StructField("wiki", T.StringType()),
        T.StructField("namespace", T.IntegerType()),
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

    On ne garde que les articles (namespace 0) des wikis suivis, pour limiter la
    taille de l'état (commonswiki, par exemple, ferait exploser le nombre de pages).
    On compte par (fenêtre, wiki, page). Le classement « top 10 » se fait à la
    lecture (Elasticsearch / Kibana) : en mode update, un lot ne contient que
    les lignes modifiées, un classement fait ici serait faux.
    """
    articles = evenements.filter(F.col("wiki").isin(*WIKIS_SUIVIS) & (F.col("namespace") == 0))
    return (
        articles.groupBy(F.window("event_time", "15 minutes", "1 minute"), "wiki", "title")
        .count()
        .withColumnRenamed("count", "nb_modifications")
    )


def preparer_pour_elasticsearch(indicateur, nom):
    """Renomme les colonnes comme dans le mapping (serving/templates/)."""
    return (
        indicateur.withColumn("indicateur", F.lit(nom))
        .withColumn("fenetre_debut", F.date_format("window.start", FORMAT_DATE))
        .withColumn("fenetre_fin", F.date_format("window.end", FORMAT_DATE))
        .drop("window")
        .withColumnRenamed("title", "titre")
    )


def ecrire_lot_elasticsearch(famille, cles_id, cfg):
    """Fabrique la fonction que Spark appelle à chaque micro-lot (foreachBatch)."""

    def ecrire_lot(lot, numero_lot):
        # Un lot contient quelques centaines à quelques milliers de lignes : collect() suffit.
        lignes = [ligne.asDict() for ligne in lot.collect()]
        actions = construire_actions(lignes, famille, cles_id)
        ecrits = envoyer(creer_client(cfg.elasticsearch_url), actions)
        print(f"lot {numero_lot} : {ecrits} documents envoyés ({famille})", flush=True)

    return ecrire_lot


def demarrer_console(indicateur, nom, cfg):
    """Lance une requête qui affiche l'indicateur en console (phase de test)."""
    # Le checkpoint est sur HDFS : on peut redémarrer le job sans perte ni doublon
    checkpoint = cfg.uri_hdfs(cfg.chemin_checkpoint(f"streaming_{nom}"))
    return (
        indicateur.writeStream.queryName(nom)
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=INTERVALLE)
        .start()
    )


def demarrer_elasticsearch(indicateur, nom, cles_id, cfg):
    """Lance une requête qui écrit l'indicateur dans Elasticsearch."""
    # Checkpoint distinct de celui de la console : on ne change pas de sortie sur un même checkpoint
    checkpoint = cfg.uri_hdfs(cfg.chemin_checkpoint(f"streaming_es_{nom}"))
    return (
        indicateur.writeStream.queryName(f"es_{nom}")
        .outputMode("update")
        .foreachBatch(ecrire_lot_elasticsearch("temps-reel", cles_id, cfg))
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=INTERVALLE)
        .start()
    )


def main():
    cfg = charger_config()
    spark = (
        SparkSession.builder.appName("wikipulse-streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        # 512 Mo et 1 cœur : le worker n'a que 1 Go d'exécuteurs, partagé avec flux_silver (#14)
        .config("spark.cores.max", "1")
        .config("spark.executor.memory", "512m")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    evenements = lire_evenements(spark, cfg)
    sortie = os.environ.get("STREAMING_SORTIE", "console")

    cles = ("indicateur", "fenetre_debut", "wiki")  # ce qui identifie une ligne
    indicateurs = [
        ("ind1", modifications_par_minute(evenements), cles),
        ("ind2", part_bots_humains(evenements), cles),
        ("ind3", modifications_par_page(evenements), (*cles, "titre")),
    ]
    for nom, indicateur, cles_id in indicateurs:
        if sortie == "elasticsearch":
            prepare = preparer_pour_elasticsearch(indicateur, nom)
            demarrer_elasticsearch(prepare, nom, cles_id, cfg)
        else:
            demarrer_console(indicateur, nom, cfg)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
