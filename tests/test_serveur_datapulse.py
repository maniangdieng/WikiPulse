"""Noms du serveur partagé DataPulse (#95) : sans GROUPE, noms locaux ; avec GROUPE=g3, ceux du serveur."""

import importlib
from datetime import date
from pathlib import Path

import pytest

from common.config import charger_config, groupe, sel_pseudonymisation, topic_recentchange
from common.sql import instructions, preparer
from serving.elastic import construire_actions
from serving.purger_index import index_a_supprimer

RACINE = Path(__file__).parent.parent

# Variables que le serveur fournit à nos services (conventions, section 4) ou que nous utilisons en local.
VARIABLES = (
    "GROUPE", "DATALAKE_ROOT", "DATALAKE_DIR", "CHECKPOINTS_ROOT", "CHECKPOINT_DIR", "HDFS_URL",
    "HDFS_NAMENODE", "KAFKA_TOPIC", "ICEBERG_CATALOG", "ICEBERG_NAMESPACE_PREFIX", "ES_INDEX_PREFIX",
    "ES_USERNAME", "ES_PASSWORD", "ELASTIC_USER", "ELASTIC_PASSWORD", "HASH_SALT", "PSEUDO_SALT",
    "HADOOP_USER_NAME", "ELASTICSEARCH_URL", "ELASTICSEARCH_URL_LOCAL",
)  # fmt: skip


@pytest.fixture
def env_vide(monkeypatch):
    for nom in VARIABLES:
        monkeypatch.delenv(nom, raising=False)
    return monkeypatch


@pytest.fixture
def serveur(env_vide):
    env_vide.setenv("GROUPE", "g3")
    return env_vide


def test_sans_groupe_les_noms_locaux_ne_changent_pas(env_vide):
    cfg = charger_config()
    assert groupe() == ""
    assert cfg.chemin_bronze("pageviews", date(2026, 11, 3)) == "/datalake/bronze/pageviews/date=2026-11-03"
    assert cfg.chemin_checkpoint("streaming_es_ind1") == "/checkpoints/streaming_es_ind1"
    assert cfg.table("gold", "dim_wiki") == "lake.gold.dim_wiki"
    assert topic_recentchange() == "wiki.recentchange"
    assert cfg.alias_es("temps-reel") == "wikipulse-temps-reel"
    env_vide.setenv("ELASTIC_PASSWORD", "x")
    assert cfg.identifiants_es() == ("elastic", "x")


def test_avec_groupe_les_noms_du_serveur(serveur):
    cfg = charger_config()
    assert cfg.chemin_bronze("pageviews", "2026-11-03") == "/datalake/g3/bronze/pageviews/date=2026-11-03"
    assert cfg.chemin_checkpoint("streaming_es_ind1") == "/datalake/g3/_checkpoints/streaming_es_ind1"
    assert cfg.uri_hdfs(cfg.chemin_checkpoint("x")) == "hdfs://namenode:8020/datalake/g3/_checkpoints/x"
    assert cfg.table("silver", "pageviews") == "lake.g3_silver.pageviews"
    assert cfg.table("quarantine", "pageviews") == "lake.g3_silver.pageviews_quarantaine"
    assert topic_recentchange() == "g3.events"
    assert cfg.alias_es("croise") == "g3-croise"
    serveur.setenv("ES_PASSWORD", "y")
    assert cfg.identifiants_es() == ("g3", "y")


def test_variables_du_serveur_acceptees_telles_quelles(serveur):
    """Valeurs données par le serveur (conventions, section 4), URI complètes comprises."""
    serveur.setenv("DATALAKE_DIR", "hdfs://namenode:8020/datalake/g3")
    serveur.setenv("CHECKPOINT_DIR", "hdfs://namenode:8020/datalake/g3/_checkpoints")
    serveur.setenv("HDFS_NAMENODE", "hdfs://namenode:8020")
    serveur.setenv("KAFKA_TOPIC", "g3.recentchange")
    serveur.setenv("ES_USERNAME", "g3")
    cfg = charger_config()
    assert cfg.datalake_root == "/datalake/g3"
    assert cfg.checkpoints_root == "/datalake/g3/_checkpoints"
    assert cfg.hdfs_url == "hdfs://namenode:8020"
    assert topic_recentchange() == "g3.recentchange"
    assert cfg.es_utilisateur == "g3"


def test_prefixe_iceberg_vide_permis(serveur):
    serveur.setenv("ICEBERG_NAMESPACE_PREFIX", "")
    assert charger_config().table("gold", "x") == "lake.gold.x"


def test_sel_du_serveur(env_vide):
    env_vide.setenv("HASH_SALT", "sel-serveur")
    assert sel_pseudonymisation() == b"sel-serveur"
    env_vide.setenv("PSEUDO_SALT", "sel-local")  # notre nom reste prioritaire
    assert sel_pseudonymisation() == b"sel-local"


def test_mot_de_passe_es_absent_message_clair(serveur):
    with pytest.raises(RuntimeError, match="ES_PASSWORD"):
        charger_config().identifiants_es()


def test_scripts_sql_reecrits_pour_le_groupe(serveur):
    gold = preparer(RACINE / "sql" / "gold.sql")
    assert gold[0] == "CREATE NAMESPACE IF NOT EXISTS lake.g3_gold"
    assert all("lake.gold." not in i for i in gold)
    demo = " ".join(preparer(RACINE / "sql" / "iceberg_demo.sql"))
    assert "lake.g3_gold.fait_consultation.snapshots" in demo and "lake.g3_demo.dim_wiki" in demo


def test_quarantaine_repliee_dans_silver(serveur):
    silver = " ".join(preparer(RACINE / "sql" / "silver.sql"))
    assert "lake.g3_silver.pageviews_quarantaine" in silver
    assert "lake.g3_silver.recentchange_quarantaine" in silver
    assert "quarantine" not in silver


def test_scripts_sql_inchanges_sans_groupe(env_vide):
    assert "lake.quarantine.pageviews" in " ".join(preparer(RACINE / "sql" / "silver.sql"))
    assert preparer(RACINE / "sql" / "bronze.sql")[0] == "CREATE NAMESPACE IF NOT EXISTS lake.bronze"


def test_decoupage_des_instructions():
    texte = "-- titre\nSELECT 1;\nSELECT a,\n  b -- commentaire\nFROM t;\nSELECT 3"
    assert instructions(texte) == ["SELECT 1", "SELECT a,\n  b\nFROM t", "SELECT 3"]


def test_chaque_script_sql_se_decoupe(serveur):
    for script in sorted((RACINE / "sql").glob("*.sql")):
        requetes = preparer(script)
        assert requetes, script.name
        assert not any(r.endswith(";") for r in requetes), script.name


def test_index_elasticsearch_du_groupe(serveur):
    ligne = {"fenetre_debut": "2026-12-23T08:00:00Z", "wiki": "frwiki"}
    action = construire_actions([ligne], "temps-reel", ("wiki",))
    assert action[0]["_index"] == "g3-temps-reel-2026.12.23"


def test_retention_ne_touche_que_les_index_du_groupe(serveur):
    noms = ["g3-batch-2026.01.01", "g1-batch-2026.01.01", "wikipulse-batch-2026.01.01"]
    assert index_a_supprimer(noms, date(2026, 12, 23)) == ["g3-batch-2026.01.01"]


def test_api_lit_les_index_du_groupe(serveur):
    pytest.importorskip("fastapi")
    pytest.importorskip("elasticsearch")
    import api.main

    try:
        assert importlib.reload(api.main).ALIAS == "g3-temps-reel"
    finally:
        serveur.delenv("GROUPE")
        assert importlib.reload(api.main).ALIAS == "wikipulse-temps-reel"


def test_utilisateur_hdfs_du_groupe(env_vide):
    """Revue #102 : sur le serveur, les zones /datalake/g3 appartiennent au groupe."""
    assert charger_config().hadoop_user_name == "wikipulse"
    env_vide.setenv("GROUPE", "g3")
    assert charger_config().hadoop_user_name == "g3"
    env_vide.setenv("HADOOP_USER_NAME", "fourni-par-le-serveur")
    assert charger_config().hadoop_user_name == "fourni-par-le-serveur"


def test_adresse_es_des_scripts(env_vide):
    """Revue #102 : depuis l'hôte, localhost reste le repli ; sur le serveur, le nom du service."""
    assert charger_config().url_es_scripts() == "http://localhost:9200"
    env_vide.setenv("ELASTICSEARCH_URL_LOCAL", "http://localhost:19200")
    assert charger_config().url_es_scripts() == "http://localhost:19200"
    env_vide.delenv("ELASTICSEARCH_URL_LOCAL")
    env_vide.setenv("GROUPE", "g3")
    assert charger_config().url_es_scripts() == "http://elasticsearch:9200"
