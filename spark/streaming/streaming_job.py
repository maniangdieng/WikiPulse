"""Job Spark Structured Streaming : indicateurs temps réel de WikiPulse (#22, #23).

Lit le topic Kafka `wiki.recentchange` (clé = wiki:titre) et calcule des indicateurs sur des
fenêtres temporelles, avec un watermark de 10 minutes.

Indicateur 1 : modifications par minute et par wiki (fenêtre fixe d'une minute).
Indicateur 2 : part de robots et d'humains par wiki (fenêtre fixe de 5 minutes).
Indicateur 3 : pages les plus modifiées sur 15 minutes (fenêtre glissante, pas d'une minute).
Indicateurs croisés flux × historique (#23), calculés dans le même micro-lot que leur base :
Indicateur 4 : indicateur 1 comparé à la moyenne historique de la même heure et du même jour
               de semaine (écart en %), calculé dans la requête de l'indicateur 1.
Indicateur 5 : indicateur 3 + vues moyennes par jour de la page, calculé dans la requête 3.
Indicateur 6 : modifications de la dernière heure pour 100 000 vues historiques à la même
               heure (fenêtre d'une heure, pas d'une minute), requête dédiée.
Les références historiques sont des tables gold (spark/batch/references_historiques.py) ; la
logique de croisement est dans spark/streaming/croises.py.

Sorties (variable STREAMING_SORTIE, plusieurs possibles séparées par une virgule) :
  console        affiche les lots (essai, par défaut)
  elasticsearch  index wikipulse-temps-reel-* (ind1 à ind3) et wikipulse-croise-* (ind4 à ind6)
  iceberg        table lake.gold.indicateurs_temps_reel (MERGE : une fenêtre recalculée
                 remplace sa ligne, sans doublon)
Un redémarrage reprend au checkpoint HDFS ; les écritures sont idempotentes (_id déterministe
dans Elasticsearch, MERGE dans Iceberg), donc ni perte ni doublon.
"""

from __future__ import annotations

import os
from collections.abc import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.config import TOPIC_RECENTCHANGE, WIKIS_SUIVIS, Config, charger_config
from common.logs import get_logger
from common.spark import creer_spark
from common.verrous import ECRITURE_ICEBERG
from serving.elastic import construire_actions, creer_client, envoyer
from spark.streaming import croises

NOM_JOB = "streaming"

INTERVALLE = (
    "1 minute"  # fréquence des micro-lots : 30 s ne tenait pas (lots de 35 à 60 s mesurés, revue #87)
)

# Le checkpoint fige ce nombre au premier lancement : pour le changer,
# il faut supprimer les checkpoints sur HDFS (voir docs/conventions.md).
SHUFFLE_PARTITIONS = 8

# Le worker n'a que 1 Go d'exécuteurs, partagé avec flux_silver (#14) : 512 Mo et 1 cœur chacun.
RESSOURCES = {"spark.cores.max": "1", "spark.executor.memory": "512m"}

# Après une panne, le retard est lu en plusieurs lots au lieu d'un seul, qui pourrait dépasser la
# mémoire (collect() sur le driver). Par requête et par minute ; à ajuster après mesure.
MAX_OFFSETS_PAR_LOT = 10_000

SORTIES_VALIDES = ("console", "elasticsearch", "iceberg")

# Colonnes de lake.gold.indicateurs_temps_reel (sql/gold_indicateurs.sql), dans l'ordre de la table.
COLONNES_ICEBERG = {
    "indicateur": "string",
    "fenetre_debut": "timestamp",
    "fenetre_fin": "timestamp",
    "wiki": "string",
    "titre": "string",
    "nb_modifications": "bigint",
    "nb_total": "bigint",
    "nb_bots": "bigint",
    "nb_humains": "bigint",
    "part_bots": "double",
    "moyenne_historique": "double",
    "ecart_pct": "double",
    "reference": "string",
    "nb_jours_historique": "int",
    "vues_moyennes_jour": "double",
    "vues_historiques_heure": "double",
    "modifs_pour_100k_vues": "double",
}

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
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PAR_LOT)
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


def modifications_derniere_heure(evenements):
    """Base de l'indicateur 6 : modifications des 7 wikis suivis sur une heure, pas d'une minute.

    La référence (vues historiques) n'existe que pour les wikis suivis. L'état reste petit :
    7 wikis x environ 70 fenêtres ouvertes.
    """
    suivis = evenements.filter(F.col("wiki").isin(*WIKIS_SUIVIS))
    return (
        suivis.groupBy(F.window("event_time", "1 hour", "1 minute"), "wiki")
        .count()
        .withColumnRenamed("count", "nb_modifications")
    )


# --- Préparation des documents -----------------------------------------------------------------


def normaliser(indicateur, nom):
    """Ajoute le nom de l'indicateur, remplace `window` par fenetre_debut / fenetre_fin (dates)
    et renomme `title` en `titre`, comme dans le mapping (serving/templates/)."""
    df = (
        indicateur.withColumn("indicateur", F.lit(nom))
        .withColumn("fenetre_debut", F.col("window.start"))
        .withColumn("fenetre_fin", F.col("window.end"))
        .drop("window")
    )
    return df.withColumnRenamed("title", "titre") if "title" in df.columns else df


def vers_elasticsearch(df):
    """Dates au format texte UTC attendu par Elasticsearch."""
    return df.withColumn("fenetre_debut", F.date_format("fenetre_debut", FORMAT_DATE)).withColumn(
        "fenetre_fin", F.date_format("fenetre_fin", FORMAT_DATE)
    )


def preparer_pour_elasticsearch(indicateur, nom):
    """Renomme les colonnes comme dans le mapping (serving/templates/)."""
    return vers_elasticsearch(normaliser(indicateur, nom))


def completer_colonnes(df):
    """Toutes les colonnes de lake.gold.indicateurs_temps_reel, dans l'ordre et avec leur type.

    Un indicateur ne remplit que ses colonnes : les autres sont nulles. MERGE ... INSERT *
    exige que la source ait toutes les colonnes de la table.
    """
    colonnes = [
        (F.col(nom) if nom in df.columns else F.lit(None)).cast(type_sql).alias(nom)
        for nom, type_sql in COLONNES_ICEBERG.items()
    ]
    return df.select(*colonnes)


def requete_fusion_indicateurs(vue, table, debut_min, debut_max, indicateur):
    """MERGE d'un lot dans la table gold : remplace la ligne d'une fenêtre déjà écrite.

    La clé d'une ligne est (indicateur, fenetre_debut, wiki, titre) ; `<=>` compare aussi les
    titres nuls (indicateurs sans page). Les bornes sur fenetre_debut limitent la lecture
    aux partitions (jours) du lot. L'indicateur est aussi donné en clair dans le ON : plusieurs requêtes
    du job font un MERGE en même temps dans la même table, et Iceberg ne les juge sans conflit que
    si leurs filtres ne se recoupent pas (sinon « Found conflicting files » et le job s'arrête).
    """
    return f"""
        MERGE INTO {table} t
        USING {vue} s
        ON t.indicateur = '{indicateur}' AND t.indicateur = s.indicateur
           AND t.wiki = s.wiki AND t.fenetre_debut = s.fenetre_debut
           AND t.titre <=> s.titre
           AND t.fenetre_debut >= TIMESTAMP '{debut_min}' AND t.fenetre_debut <= TIMESTAMP '{debut_max}'
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """  # noqa: S608 : table et bornes viennent du code, pas d'une saisie


def lire_sorties(valeur: str | None = None) -> tuple[str, ...]:
    """Sorties demandées par STREAMING_SORTIE, par exemple « elasticsearch,iceberg »."""
    brut = os.environ.get("STREAMING_SORTIE", "console") if valeur is None else valeur
    sorties = tuple(dict.fromkeys(m.strip() for m in brut.split(",") if m.strip()))
    inconnues = [m for m in sorties if m not in SORTIES_VALIDES]
    if not sorties or inconnues:
        raise ValueError(f"STREAMING_SORTIE invalide : {brut!r} (attendu : {', '.join(SORTIES_VALIDES)})")
    return sorties


# --- Écriture -----------------------------------------------------------------------------------


def ecrire_iceberg(base, table, vue, indicateur):
    """Fusionne les lignes d'un indicateur dans lake.gold.indicateurs_temps_reel. Renvoie leur nombre.

    `localCheckpoint` fige le lot : avec `persist`, le plan du lot gardait une référence aux tables de
    référence Iceberg et le MERGE échouait (« No plan for TableReference »).
    """
    complet = completer_colonnes(base).localCheckpoint()
    bornes = complet.agg(F.min("fenetre_debut").alias("mini"), F.max("fenetre_debut").alias("maxi")).first()
    if bornes["mini"] is None:
        return 0
    complet.createOrReplaceTempView(vue)
    with ECRITURE_ICEBERG:
        complet.sparkSession.sql(
            requete_fusion_indicateurs(vue, table, bornes["mini"], bornes["maxi"], indicateur)
        )
    return complet.count()


def publier(df, nom, famille, cles_id, cfg, sorties, numero_lot, log):
    """Écrit les lignes d'un indicateur dans les sorties demandées."""
    base = normaliser(df, nom).persist()
    try:
        if "console" in sorties:
            base.show(30, truncate=False)
        if "elasticsearch" in sorties:
            lignes = [ligne.asDict() for ligne in vers_elasticsearch(base).collect()]
            actions = construire_actions(lignes, famille, cles_id)
            ecrits = envoyer(creer_client(cfg.elasticsearch_url), actions)
            log.info("lot %d : %d documents Elasticsearch (%s)", numero_lot, ecrits, nom)
        if "iceberg" in sorties:
            vue = f"lot_{nom}_{numero_lot}"
            fusionnees = ecrire_iceberg(base, cfg.table("gold", "indicateurs_temps_reel"), vue, nom)
            log.info("lot %d : %d lignes Iceberg (%s)", numero_lot, fusionnees, nom)
    finally:
        base.unpersist()


def fabriquer_ecriture(nom, cles_id, cfg: Config, sorties, croisements=(), publier_base=True):
    """Fabrique la fonction que Spark appelle à chaque micro-lot (foreachBatch).

    croisements : liste de (nom, fonction(lot) -> DataFrame, cles_id) calculés sur le même lot.
    Un croisement qui échoue (référence absente ou illisible) est journalisé et ne coupe pas
    l'indicateur de base : la fenêtre sera recalculée au lot suivant.
    """
    log = get_logger(NOM_JOB)

    def ecrire_lot(lot, numero_lot):
        if lot.isEmpty():
            return
        lot.persist()
        try:
            if publier_base:
                publier(lot, nom, "temps-reel", cles_id, cfg, sorties, numero_lot, log)
            for nom_croise, calculer, cles_croise in croisements:
                try:
                    publier(calculer(lot), nom_croise, "croise", cles_croise, cfg, sorties, numero_lot, log)
                except Exception as erreur:  # noqa: BLE001 : voir la docstring
                    log.warning(
                        "lot %d : %s ignoré (%s: %s)", numero_lot, nom_croise, type(erreur).__name__, erreur
                    )
        finally:
            lot.unpersist()

    return ecrire_lot


# --- Croisements avec l'historique (#23) --------------------------------------------------------


def croisement_ind4(cfg: Config) -> Callable[[DataFrame], DataFrame]:
    """Lot de l'indicateur 1 -> indicateur 4 (référence relue à chaque lot)."""

    def calculer(lot):
        reference = lot.sparkSession.table(cfg.table("gold", "ref_modifs_horaires"))
        return croises.croiser_ind4(lot, reference)

    return calculer


def croisement_ind5(cfg: Config) -> Callable[[DataFrame], DataFrame]:
    """Lot de l'indicateur 3 -> indicateur 5.

    On ne lit dans la référence (des millions de pages) que les titres du lot : le filtre
    `isin` est poussé vers Iceberg, la jointure porte sur quelques dizaines de lignes.
    """

    def calculer(lot):
        # La sélection est recalculée à chaque usage : c'est un classement sur le lot déjà persisté.
        selection = croises.pages_a_enrichir(lot)
        titres = [ligne["titre_cle"] for ligne in selection.select("titre_cle").distinct().collect()]
        wikis = [ligne["wiki"] for ligne in selection.select("wiki").distinct().collect()]
        vues = lot.sparkSession.table(cfg.table("gold", "ref_vues_pages")).where(
            F.col("wiki").isin(*wikis) & F.col("titre").isin(*titres)
        )
        return croises.croiser_ind5(selection, vues)

    return calculer


def croisement_ind6(cfg: Config) -> Callable[[DataFrame], DataFrame]:
    """Lot « modifications de la dernière heure » -> indicateur 6."""

    def calculer(lot):
        vues = lot.sparkSession.table(cfg.table("gold", "ref_vues_horaires"))
        return croises.croiser_ind6(lot, vues)

    return calculer


# --- Démarrage ------------------------------------------------------------------------------------


def demarrer(indicateur, nom, cles_id, cfg, sorties, croisements=(), publier_base=True):
    """Lance la requête d'un indicateur, avec son propre checkpoint HDFS."""
    # Un checkpoint par indicateur. Celui de la console est distinct : on ne change pas de
    # sortie sur un même checkpoint. Ajouter ou retirer elasticsearch / iceberg ne change pas
    # la requête, donc le checkpoint reste valable.
    console = sorties == ("console",)
    checkpoint = cfg.uri_hdfs(cfg.chemin_checkpoint(f"streaming_{nom}" if console else f"streaming_es_{nom}"))
    return (
        indicateur.writeStream.queryName(nom if console else f"es_{nom}")
        .outputMode("update")
        .foreachBatch(fabriquer_ecriture(nom, cles_id, cfg, sorties, croisements, publier_base))
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=INTERVALLE)
        .start()
    )


def demarrer_indicateurs(spark, cfg: Config, sorties):
    """Démarre les requêtes des indicateurs 1 à 6 dans la session donnée, sans attendre leur fin."""
    evenements = lire_evenements(spark, cfg)
    cles = ("indicateur", "fenetre_debut", "wiki")  # ce qui identifie une ligne
    cles_page = (*cles, "titre")

    # (nom, agrégat, clés de ses lignes, croisements calculés sur le même lot, publier la base ?)
    requetes = [
        ("ind1", modifications_par_minute(evenements), cles,
         [("ind4", croisement_ind4(cfg), cles)], True),
        ("ind2", part_bots_humains(evenements), cles, [], True),
        ("ind3", modifications_par_page(evenements), cles_page,
         [("ind5", croisement_ind5(cfg), cles_page)], True),
        # La base de l'indicateur 6 (comptes sur une heure) n'est publiée que croisée.
        ("ind6", modifications_derniere_heure(evenements), cles,
         [("ind6", croisement_ind6(cfg), cles)], False),
    ]  # fmt: skip
    for nom, indicateur, cles_id, croisements, publier_base in requetes:
        demarrer(indicateur, nom, cles_id, cfg, sorties, croisements, publier_base)


def main():
    cfg = charger_config()
    sorties = lire_sorties()
    spark = creer_spark(NOM_JOB, cfg=cfg, conf=RESSOURCES)
    spark.conf.set("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
    spark.sparkContext.setLogLevel("WARN")
    demarrer_indicateurs(spark, cfg, sorties)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
