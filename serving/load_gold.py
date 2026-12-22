"""Gold → Elasticsearch : indicateurs batch 7, 8 et 9 d'une date (#24).

    spark-submit /opt/wikipulse/serving/load_gold.py --date 2026-11-03

Indicateur 7 : top 20 des articles les plus consultés, par wiki, pour le jour. Lu dans gold.top_pages_jour
               (les 100 premières pages du batch), avec le même filtre que sql/analytique.sql.
Indicateur 8 : répartition des consultations entre accès (desktop, mobile-web), par wiki.
Indicateur 9 : consultations par heure et jour de semaine pour frwiki, enwiki et wowiki (carte
               de chaleur ; le jour de semaine est celui de la date chargée).

Source : gold.top_pages_jour (indicateur 7) et le schéma en étoile gold (fait_consultation et ses
dimensions, indicateurs 8 et 9), #17 et #19.
Destination : index `wikipulse-batch-AAAA.MM.JJ` (mapping : serving/templates/batch.json).

Idempotent : le `_id` de chaque document est un hachage de sa clé (indicateur, jour, wiki, et rang,
accès ou heure). Recharger une date remplace les documents, sans doublon.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta

from pyspark.sql import Column, DataFrame, Window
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

# Pages qui ne sont pas des articles : même filtre que sql/analytique.sql (#19, requête 1), pour que
# le top 20 du tableau de bord et celui du SQL soient identiques. tests/test_serving_batch.py compare
# ces trois constantes au fichier SQL : si l'une change, l'autre doit suivre.
PAGES_ACCUEIL = (
    "-", "Main_Page", "Wikipédia:Accueil_principal", "Wikipedia:Portada", "Wikipedia:Hauptseite",
    "الصفحة_الرئيسة", "Wikipédia:Página_principal", "Xët_wu_njëkk",
)  # fmt: skip
MOTIF_ESPACES_DE_NOMS = (
    r"(?i)^(special|spécial|especial|spezial|خاص|jagleel|user|utilisateur|usuario|usuário|usuário\(a\)|benutzer|"
    r"مستخدم|jëfandikukat|wikipedia|wikipédia|ويكيبيديا|file|fichier|archivo|datei|ficheiro|ملف|dencukaay|portal|"
    r"portail|بوابة|category|catégorie|categoría|categoria|kategorie|تصنيف|wàll|help|aide|ayuda|ajuda|hilfe|template|"
    r"modèle|plantilla|predefinição|vorlage|قالب|royuwaay):"
)
MOTIF_DISCUSSION = r"(?i)^[^:]*(talk|discussion|discusión|discussão|diskussion|نقاش|waxtaan)[^:]*:"


def titre_lisible(titre: Column) -> Column:
    """Titre Pageviews -> titre affichable : « Caf%C3%A9_noir » devient « Café noir ».

    Un « % » qui n'est pas un code valide (« 100% ») laisse le titre tel quel, et le « + » n'est pas lu
    comme une espace. Même décodage que spark/streaming/croises.py (#23), recopié ici pour que cette PR
    ne dépende pas de l'autre : à factoriser dans common/ quand les deux seront fusionnées.
    """
    decode = F.coalesce(F.try_url_decode(F.regexp_replace(titre, r"\+", "%2B")), titre)
    return F.regexp_replace(decode, "_", " ")


def est_article(titre: Column) -> Column:
    """Vrai pour une page qui n'est ni une page d'accueil, ni un espace de noms, ni une discussion."""
    return ~titre.isin(*PAGES_ACCUEIL) & ~titre.rlike(MOTIF_ESPACES_DE_NOMS) & ~titre.rlike(MOTIF_DISCUSSION)


def vues_du_jour(fait, dim_wiki, dim_acces, dim_temps, jour: date) -> DataFrame:
    """Une ligne par consultation du jour, avec les libellés des dimensions.

    Colonnes : wiki, acces, heure, jour_semaine, count_views. Pas de jointure avec dim_page (des millions
    de pages) : les indicateurs 8 et 9 n'ont pas besoin du titre.
    """
    debut = datetime.combine(jour, time())
    du_jour = (F.col("ts") >= F.lit(debut)) & (F.col("ts") < F.lit(debut + timedelta(days=1)))
    return (
        fait.where(du_jour)
        .join(dim_wiki.select("id_wiki", "wiki"), "id_wiki")
        .join(dim_acces, "id_acces")
        .join(dim_temps.select("ts", "heure", "jour_semaine"), "ts")
        .select("wiki", "acces", "heure", "jour_semaine", "count_views")
    )


def indicateur7(top_pages: DataFrame) -> DataFrame:
    """Top 20 des articles par wiki : wiki, titre (lisible), vues, rang.

    top_pages : lake.gold.top_pages_jour du jour (date, wiki, titre, vues). Le batch a déjà gardé les 100
    pages les plus vues par wiki ; on écarte les non-articles puis on garde 20 pages, comme le SQL.
    """
    articles = top_pages.where(est_article(F.col("titre")))
    rang = Window.partitionBy("wiki").orderBy(F.desc("vues"), F.asc("titre"))
    lisible = titre_lisible(F.col("titre"))
    return (
        articles.withColumn("rang", F.row_number().over(rang))
        .where(F.col("rang") <= TOP)
        .select(
            "wiki",
            lisible.alias("titre"),
            F.col("vues").cast("long").alias("vues"),
            F.col("rang").cast("int"),
        )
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

    def lire(nom):
        return spark.table(cfg.table("gold", nom))

    top = lire("top_pages_jour").where(F.col("date") == F.lit(jour))
    vues = vues_du_jour(
        lire("fait_consultation"), lire("dim_wiki"), lire("dim_acces"), lire("dim_temps"), jour
    ).persist()
    if top.isEmpty() or vues.isEmpty():
        raise RuntimeError(f"Aucune consultation gold pour le {jour} : lancer d'abord silver_to_gold")

    # Quelques centaines de lignes au plus (7 wikis x 20 pages + 14 accès + 72 heures) : collect() suffit.
    sources = ((indicateur7, top), (indicateur8, vues), (indicateur9, vues))
    lignes = [[r.asDict() for r in calculer(source).collect()] for calculer, source in sources]
    actions = construire_documents(jour, *lignes)
    ecrits = envoyer(creer_client(cfg.elasticsearch_url), actions)
    log.info("%s : %d documents envoyés (ind7=%d ind8=%d ind9=%d)", jour, ecrits, *(len(x) for x in lignes))
    spark.stop()


if __name__ == "__main__":
    main()
