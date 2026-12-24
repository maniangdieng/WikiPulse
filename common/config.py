"""Configuration et noms partagés (miroir de docs/conventions.md).

Toutes les valeurs viennent de variables d'environnement (fichier .env chargé par Docker Compose),
avec une valeur par défaut qui correspond au réseau Docker du projet.
Importer ces constantes au lieu de recopier les chaînes dans son code.
"""

from __future__ import annotations

import os
import re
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


# Champs retirés des événements avant l'envoi dans Kafka (cf. docs/conventions.md §4, à confirmer dans #13)
CHAMPS_RETIRES: tuple[str, ...] = ("user", "comment", "parsedcomment", "log_params", "log_action_comment")


def _env(nom: str, defaut: str) -> str:
    valeur = os.environ.get(nom, "").strip()
    return valeur or defaut


def _premiere_env(noms: tuple[str, ...], defaut: str) -> str:
    """Valeur de la première variable renseignée parmi `noms` (nos noms d'abord, puis ceux du serveur)."""
    for nom in noms:
        valeur = os.environ.get(nom, "").strip()
        if valeur:
            return valeur
    return defaut


def _env_vide_permise(nom: str, defaut: str) -> str:
    """Comme _env, mais une variable définie et vide reste vide (ex. ICEBERG_NAMESPACE_PREFIX=)."""
    valeur = os.environ.get(nom)
    return defaut if valeur is None else valeur.strip()


def _chemin_hdfs(valeur: str) -> str:
    """hdfs://namenode:8020/datalake/g3 -> /datalake/g3 ; un chemin simple est rendu tel quel."""
    if "://" in valeur:
        valeur = "/" + valeur.split("://", 1)[1].partition("/")[2]
    return valeur.rstrip("/") or "/"


# --- Groupe sur le serveur partagé DataPulse (#95, #101) ---------------------------------------
# Sans GROUPE (postes de l'équipe, CI) : noms de notre plateforme Docker Compose.
# Avec GROUPE=g3 (fourni par le serveur à nos services, passé par le DAG à nos jobs) : noms imposés
# par les conventions du serveur, chacun surchargeable par sa variable.
def groupe() -> str:
    return _env("GROUPE", "")


# --- Kafka -------------------------------------------------------------------------------------
def topic_recentchange() -> str:
    """wiki.recentchange en local ; g3.events sur le serveur (variable KAFKA_TOPIC du serveur)."""
    g = groupe()
    return _env("KAFKA_TOPIC", f"{g}.events" if g else "wiki.recentchange")


# Lu au démarrage du processus : les services reçoivent leurs variables avant de démarrer.
TOPIC_RECENTCHANGE = topic_recentchange()


@dataclass(frozen=True)
class Config:
    """Paramètres d'exécution. Utiliser `charger_config()` pour l'instance courante."""

    groupe: str = field(default_factory=groupe)
    hdfs_url: str = field(
        default_factory=lambda: _premiere_env(("HDFS_URL", "HDFS_NAMENODE"), "hdfs://namenode:8020")
    )
    # Serveur : DATALAKE_DIR=hdfs://namenode:8020/datalake/g3 (on n'en garde que le chemin).
    datalake_root: str = field(
        default_factory=lambda: _chemin_hdfs(
            _premiere_env(
                ("DATALAKE_ROOT", "DATALAKE_DIR"), f"/datalake/{groupe()}" if groupe() else "/datalake"
            )
        )
    )
    # Serveur : CHECKPOINT_DIR=hdfs://namenode:8020/datalake/g3/_checkpoints.
    checkpoints_root: str = field(
        default_factory=lambda: _chemin_hdfs(
            _premiere_env(
                ("CHECKPOINTS_ROOT", "CHECKPOINT_DIR"),
                f"/datalake/{groupe()}/_checkpoints" if groupe() else "/checkpoints",
            )
        )
    )
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "kafka:9092"))
    iceberg_catalog: str = field(default_factory=lambda: _env("ICEBERG_CATALOG", "lake"))
    # Serveur : tables lake.g3_bronze.… ; en local : lake.bronze.…
    iceberg_prefixe: str = field(
        default_factory=lambda: _env_vide_permise(
            "ICEBERG_NAMESPACE_PREFIX", f"{groupe()}_" if groupe() else ""
        )
    )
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
    # Serveur : index g3-* ; en local : wikipulse-*
    prefixe_index: str = field(
        default_factory=lambda: _env("ES_INDEX_PREFIX", f"{groupe()}-" if groupe() else "wikipulse-")
    )
    # Serveur : compte g3 (ES_USERNAME / ES_PASSWORD) ; en local : elastic / ELASTIC_PASSWORD.
    es_utilisateur: str = field(
        default_factory=lambda: _premiere_env(("ES_USERNAME", "ELASTIC_USER"), groupe() or "elastic")
    )

    # --- WebHDFS (issue #11) -------------------------------------------------------------------
    webhdfs_url: str = field(
        default_factory=lambda: _env("WEBHDFS_URL", "http://namenode:9870")
    )
    # Propriétaire des zones HDFS : wikipulse en local, le groupe (g3) sur le serveur DataPulse,
    # sauf si le serveur fournit lui-même HADOOP_USER_NAME.
    hadoop_user_name: str = field(
        default_factory=lambda: _env("HADOOP_USER_NAME", groupe() or "wikipulse")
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
    def espace(self, zone: str) -> str:
        """Espace de noms Iceberg d'une zone, ex. lake.silver (local) ou lake.g3_silver (serveur)."""
        if zone not in ZONES:
            raise ValueError(f"Zone inconnue : {zone!r} (attendu : {', '.join(ZONES)})")
        return f"{self.iceberg_catalog}.{self.iceberg_prefixe}{zone}"

    def table(self, zone: str, nom: str) -> str:
        """Nom complet d'une table, ex. lake.silver.pageviews (lake.g3_silver.pageviews sur le serveur).

        Le serveur ne donne pas d'espace de quarantaine au groupe (#100) : les rejets vont dans
        silver, ex. lake.g3_silver.pageviews_quarantaine.
        """
        if zone == "quarantine" and self.groupe:
            return f"{self.espace('silver')}.{nom}_quarantaine"
        return f"{self.espace(zone)}.{nom}"

    def qualifier_sql(self, texte: str) -> str:
        """Réécrit lake.<zone> (et lake.demo) dans un script de sql/ pour l'espace du groupe.

        Les scripts restent écrits avec lake.gold.… : ils se lisent tels quels en local.
        Sur le serveur, les noms de quarantaine suivent le même repli que table().
        """
        if self.groupe:
            texte = re.sub(
                r"\blake\.quarantine\.(\w+)", lambda m: self.table("quarantine", m.group(1)), texte
            )
            texte = re.sub(r"\blake\.quarantine\b", "lake.silver", texte)
        zones = "|".join((*ZONES, "demo"))
        return re.sub(
            rf"\blake\.({zones})\b",
            lambda m: f"{self.iceberg_catalog}.{self.iceberg_prefixe}{m.group(1)}",
            texte,
        )

    # --- Elasticsearch -------------------------------------------------------------------------
    def url_es_scripts(self) -> str:
        """Adresse d'Elasticsearch pour les scripts lancés à la main (purge, mesures).

        ELASTICSEARCH_URL_LOCAL (depuis l'hôte) ou ELASTICSEARCH_URL si définies ; sinon localhost:9200
        sur nos postes, le nom interne du service sur le serveur DataPulse.
        """
        return _premiere_env(
            ("ELASTICSEARCH_URL_LOCAL", "ELASTICSEARCH_URL"),
            self.elasticsearch_url if self.groupe else "http://localhost:9200",
        )

    def alias_es(self, famille: str) -> str:
        """Alias de lecture d'une famille, ex. wikipulse-temps-reel (local) ou g3-temps-reel (serveur)."""
        return f"{self.prefixe_index}{famille}"

    def identifiants_es(self) -> tuple[str, str]:
        """(utilisateur, mot de passe) d'Elasticsearch ; erreur explicite si le mot de passe manque."""
        mot_de_passe = _premiere_env(("ES_PASSWORD", "ELASTIC_PASSWORD"), "")
        if not mot_de_passe:
            raise RuntimeError(
                "Mot de passe Elasticsearch absent : ES_PASSWORD (serveur) ou ELASTIC_PASSWORD (.env)."
            )
        return self.es_utilisateur, mot_de_passe


def charger_config() -> Config:
    """Lit l'environnement au moment de l'appel (pratique pour les tests)."""
    return Config()


def sel_pseudonymisation() -> bytes:
    """Clé secrète de pseudonymisation : PSEUDO_SALT (.env) ou HASH_SALT (serveur DataPulse).

    Lève une erreur si elle est absente ou laissée à la valeur factice : on refuse de
    pseudonymiser avec une clé connue de tous.
    """
    sel = _premiere_env(("PSEUDO_SALT", "HASH_SALT"), "")
    if not sel or sel == "changeme":
        raise RuntimeError(
            "PSEUDO_SALT (ou HASH_SALT) absent ou factice : renseignez-le dans .env (openssl rand -hex 32)."
        )
    return sel.encode("utf-8")


def _jour(jour: date | str) -> str:
    texte = jour.isoformat() if isinstance(jour, date) else str(jour)
    date.fromisoformat(texte)  # valide le format AAAA-MM-JJ
    return texte
