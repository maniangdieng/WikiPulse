"""Configuration et noms partagés (miroir de docs/conventions.md).

Toutes les valeurs viennent de variables d'environnement (fichier .env chargé par Docker Compose),
avec une valeur par défaut qui correspond au réseau Docker du projet.
Importer ces constantes au lieu de recopier les chaînes dans son code.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date

# --- Wikis suivis (silver et gold) -------------------------------------------------------------
WIKIS_SUIVIS: tuple[str, ...] = ("frwiki", "enwiki", "eswiki", "dewiki", "arwiki", "ptwiki", "wowiki")


def wiki_depuis_code_pageviews(code: str) -> str | None:
    """Nom du wiki (ex. frwiki) à partir du code de domaine des fichiers Pageviews.

    Les fichiers Pageviews utilisent `fr` (Wikipédia bureau) et `fr.m` (Wikipédia mobile) ;
    les autres projets (`fr.b` Wikilivres, `fr.m.d` Wiktionnaire…) renvoient None.
    """
    parties = code.strip().lower().split(".")
    if not parties[0] or parties[1:] not in ([], ["m"]):
        return None
    return f"{parties[0]}wiki"


# --- Zones du lakehouse ------------------------------------------------------------------------
ZONES: tuple[str, ...] = ("bronze", "silver", "gold", "quarantine")

# --- Kafka -------------------------------------------------------------------------------------
TOPIC_RECENTCHANGE = "wiki.recentchange"

# Champs retirés des événements avant l'envoi dans Kafka (cf. docs/conventions.md §4, à confirmer dans #13)
CHAMPS_RETIRES: tuple[str, ...] = ("user", "comment", "parsedcomment", "log_params", "log_action_comment")


def _env(nom: str, defaut: str) -> str:
    valeur = os.environ.get(nom, "").strip()
    return valeur or defaut


@dataclass(frozen=True)
class Config:
    """Paramètres d'exécution. Utiliser `charger_config()` pour l'instance courante."""

    hdfs_url: str = field(default_factory=lambda: _env("HDFS_URL", "hdfs://namenode:8020"))
    datalake_root: str = field(default_factory=lambda: _env("DATALAKE_ROOT", "/datalake"))
    checkpoints_root: str = field(default_factory=lambda: _env("CHECKPOINTS_ROOT", "/checkpoints"))
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "kafka:9092"))
    iceberg_catalog: str = field(default_factory=lambda: _env("ICEBERG_CATALOG", "lake"))
    iceberg_rest_uri: str = field(
        default_factory=lambda: _env("ICEBERG_REST_URI", "http://iceberg-rest:8181")
    )
    iceberg_warehouse: str = field(
        default_factory=lambda: _env(
            "ICEBERG_WAREHOUSE", f"{_env('HDFS_URL', 'hdfs://namenode:8020').rstrip('/')}/datalake/warehouse"
        )
    )
    spark_master: str = field(default_factory=lambda: _env("SPARK_MASTER", "spark://spark-master:7077"))
    elasticsearch_url: str = field(
        default_factory=lambda: _env("ELASTICSEARCH_URL", "http://elasticsearch:9200")
    )

    # --- WebHDFS (issue #11) -------------------------------------------------------------------
    webhdfs_url: str = field(
        default_factory=lambda: _env("WEBHDFS_URL", "http://namenode:9870")
    )
    hadoop_user_name: str = field(
        default_factory=lambda: _env("HADOOP_USER_NAME", "wikipulse")
    )

    # --- Chemins HDFS --------------------------------------------------------------------------
    def chemin_bronze(self, source: str, jour: date | str) -> str:
        """Dossier HDFS d'une partition bronze, ex. /datalake/bronze/pageviews/date=2026-11-03."""
        return f"{self.datalake_root}/bronze/{source}/date={_jour(jour)}"

    def chemin_checkpoint(self, job: str) -> str:
        return f"{self.checkpoints_root}/{job}"

    def uri_hdfs(self, chemin: str) -> str:
        """Chemin absolu complet, ex. hdfs://namenode:8020/datalake/…"""
        return f"{self.hdfs_url.rstrip('/')}/{chemin.lstrip('/')}"

    # --- Tables Iceberg ------------------------------------------------------------------------
    def table(self, zone: str, nom: str) -> str:
        """Nom complet d'une table Iceberg, ex. lake.silver.pageviews."""
        if zone not in ZONES:
            raise ValueError(f"Zone inconnue : {zone!r} (attendu : {', '.join(ZONES)})")
        return f"{self.iceberg_catalog}.{zone}.{nom}"


def charger_config() -> Config:
    """Lit l'environnement au moment de l'appel (pratique pour les tests)."""
    return Config()


def sel_pseudonymisation() -> bytes:
    """Clé secrète de pseudonymisation (variable PSEUDO_SALT de .env).

    Lève une erreur si elle est absente ou laissée à la valeur factice : on refuse de
    pseudonymiser avec une clé connue de tous.
    """
    sel = os.environ.get("PSEUDO_SALT", "").strip()
    if not sel or sel == "changeme":
        raise RuntimeError("PSEUDO_SALT absent ou factice : renseignez-le dans .env (openssl rand -hex 32).")
    return sel.encode("utf-8")


def _jour(jour: date | str) -> str:
    texte = jour.isoformat() if isinstance(jour, date) else str(jour)
    date.fromisoformat(texte)  # valide le format AAAA-MM-JJ
    return texte
