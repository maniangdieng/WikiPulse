"""Gold → Elasticsearch : indicateurs batch 7, 8 et 9 d'une date (#24).

    spark-submit /opt/wikipulse/serving/load_gold.py --date 2026-11-03

Indicateur 7 : top 20 des articles les plus consultés, par wiki, pour le jour.
Indicateur 8 : répartition des consultations entre accès (desktop, mobile-web), par wiki.
Indicateur 9 : consultations par heure et jour de semaine pour frwiki, enwiki et wowiki (carte
               de chaleur ; le jour de semaine est celui de la date chargée).

Source : le schéma en étoile gold (fait_consultation et ses dimensions, #17).
Destination : index `wikipulse-batch-AAAA.MM.JJ` (mapping : serving/templates/batch.json).

Idempotent : le `_id` de chaque document est un hachage de sa clé (indicateur, jour, wiki, et rang,
accès ou heure). Recharger une date remplace les documents, sans doublon.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common.config import charger_config
from common.logs import get_logger
from common.spark import creer_spark
from serving.elastic import construire_actions, creer_client, envoyer

TOP = 20
WIKIS_CARTE = ("frwiki", "enwiki", "wowiki")
FAMILLE = "batch"

# Clés d'identité des documents de chaque indicateur (le jour est déjà dans le nom de l'index).
CLES = {
    "ind7": ("indicateur", "jour", "wiki", "rang"),
    "ind8": ("indicateur", "jour", "wiki", "acces"),
    "ind9": ("indicateur", "jour", "wiki", "heure"),
}

# Pages qui ne sont pas des articles : espaces de noms (« Spécial:Recherche », « Wikipédia:… ») et
# pages d'accueil, qui écrasent tout classement. « - » est le titre vide des fichiers Pageviews.
PAGES_ACCUEIL = ("Main_Page", "Pagina_principal", "Hauptseite", "-")


def vues_du_jour(fait, dim_page, dim_wiki, dim_acces, dim_temps, jour: date) -> DataFrame:
    """Une ligne par consultation du jour, avec les libellés des dimensions.

    Colonnes : wiki, titre, acces, heure, jour_semaine, count_views.
    """
    debut = datetime.combine(jour, time())
    du_jour = (F.col("ts") >= F.lit(debut)) & (F.col("ts") < F.lit(debut + timedelta(days=1)))
    return (
        fait.where(du_jour)
        .join(dim_wiki.select("id_wiki", "wiki"), "id_wiki")
        .join(dim_page.select("id_page", "titre"), "id_page")
        .join(dim_acces, "id_acces")
        .join(dim_temps.select("ts", "heure", "jour_semaine"), "ts")
        .select("wiki", "titre", "acces", "heure", "jour_semaine", "count_views")
    )


def indicateur7(vues: DataFrame) -> DataFrame:
    """Top 20 des articles par wiki : wiki, titre (lisible), vues, rang."""
    articles = vues.where(~F.col("titre").contains(":") & ~F.col("titre").isin(*PAGES_ACCUEIL))
    par_page = articles.groupBy("wiki", "titre").agg(F.sum("count_views").alias("vues"))
    rang = Window.partitionBy("wiki").orderBy(F.desc("vues"), F.asc("titre"))
    return (
        par_page.withColumn("rang", F.row_number().over(rang))
        .where(F.col("rang") <= TOP)
        .select("wiki", F.regexp_replace("titre", "_", " ").alias("titre"), "vues", F.col("rang").cast("int"))
    )


def indicateur8(vues: DataFrame) -> DataFrame:
    """Répartition desktop / mobile-web par wiki : wiki, acces, vues, part_vues."""
    par_acces = vues.groupBy("wiki", "acces").agg(F.sum("count_views").alias("vues"))
    total = Window.partitionBy("wiki")
    return par_acces.select(
        "wiki", "acces", "vues", F.round(F.col("vues") / F.sum("vues").over(total), 4).alias("part_vues")
    )


def indicateur9(vues: DataFrame) -> DataFrame:
    """Consultations par heure pour les wikis de la carte : wiki, heure, jour_semaine, vues."""
    return (
        vues.where(F.col("wiki").isin(*WIKIS_CARTE))
        .groupBy("wiki", "heure", "jour_semaine")
        .agg(F.sum("count_views").alias("vues"))
        .select("wiki", F.col("heure").cast("int"), F.col("jour_semaine").cast("int"), "vues")
    )


def construire_documents(jour: date, lignes7, lignes8, lignes9) -> list[dict]:
    """Lignes des trois indicateurs (dictionnaires) -> actions d'indexation Elasticsearch."""
    jour_texte = jour.isoformat()
    actions = []
    for nom, lignes in (("ind7", lignes7), ("ind8", lignes8), ("ind9", lignes9)):
        documents = [{"indicateur": nom, "jour": jour_texte, **ligne} for ligne in lignes]
        actions += construire_actions(documents, FAMILLE, CLES[nom], champ_date="jour")
    return actions


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="AAAA-MM-JJ")
    jour = parser.parse_args().date

    cfg = charger_config()
    log = get_logger("load_gold")
    spark = creer_spark("load_gold", cfg=cfg)

    t = {
        nom: spark.table(cfg.table("gold", nom))
        for nom in ("fait_consultation", "dim_page", "dim_wiki", "dim_acces", "dim_temps")
    }
    vues = vues_du_jour(
        t["fait_consultation"], t["dim_page"], t["dim_wiki"], t["dim_acces"], t["dim_temps"], jour
    ).persist()
    if vues.isEmpty():
        raise RuntimeError(f"Aucune consultation gold pour le {jour} : lancer d'abord silver_to_gold")

    # Quelques centaines de lignes au plus (7 wikis x 20 pages + 14 accès + 72 heures) : collect() suffit.
    lignes = [[r.asDict() for r in f(vues).collect()] for f in (indicateur7, indicateur8, indicateur9)]
    actions = construire_documents(jour, *lignes)
    ecrits = envoyer(creer_client(cfg.elasticsearch_url), actions)
    log.info("%s : %d documents envoyés (ind7=%d ind8=%d ind9=%d)", jour, ecrits, *(len(x) for x in lignes))
    spark.stop()


if __name__ == "__main__":
    main()
