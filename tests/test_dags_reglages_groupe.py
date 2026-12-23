"""Les DAG ne lisent que les variables et connexions Airflow du groupe g3 (conventions DataPulse, §4).

Airflow est partagé par six groupes : lire une variable ou une connexion d'un autre groupe est une fraude.
Le test lit le texte des DAG, sans Airflow : il repère les noms passés à Variable.get,
BaseHook.get_connection et les gabarits Jinja {{ var.value.x }}, {{ var.json.x }} et {{ conn.x }}.
"""

import re
from pathlib import Path

import pytest

DOSSIER_DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"
PREFIXE = "g3_"

MOTIFS = (
    re.compile(r"Variable\.get\(\s*[rf]?[\"']([^\"']+)[\"']"),
    re.compile(r"get_connection\(\s*[rf]?[\"']([^\"']+)[\"']"),
    re.compile(r"\bvar\.(?:value|json)\.([A-Za-z0-9_]+)"),
    re.compile(r"\bvar\.(?:value|json)\.get\(\s*[\"']([^\"']+)[\"']"),
    re.compile(r"\bconn\.([A-Za-z0-9_]+)"),
)

# Un secret ne s'affiche jamais : pas de print, ni de journal, d'une valeur lue dans Airflow.
AFFICHAGE_SECRET = re.compile(r"(print|log\w*\.\w+|logging\.\w+)\([^)]*(Variable\.get|\.password)")


def noms_lus(texte: str) -> list[str]:
    """Noms de variables et de connexions Airflow cités dans le texte d'un DAG."""
    return [nom for motif in MOTIFS for nom in motif.findall(texte)]


def _dags() -> list[Path]:
    return sorted(DOSSIER_DAGS.glob("*.py"))


def test_reperage_des_noms():
    texte = """
sel = Variable.get("g3_hash_salt")
c = BaseHook.get_connection('g1_mongodb')
env_vars={"HASH_SALT": "{{ var.value.g3_hash_salt }}", "X": "{{ var.json.g2_config }}"}
mdp = "{{ conn.g3_elasticsearch.password }}"
"""
    assert noms_lus(texte) == ["g3_hash_salt", "g1_mongodb", "g3_hash_salt", "g2_config", "g3_elasticsearch"]
    assert AFFICHAGE_SECRET.search('print(Variable.get("g3_hash_salt"))')
    assert AFFICHAGE_SECRET.search("log.info(c.password)")
    assert not AFFICHAGE_SECRET.search('log.info("tâche %s", ti.task_id)')


@pytest.mark.parametrize("dag", _dags(), ids=lambda p: p.name)
def test_seulement_les_reglages_du_groupe(dag):
    texte = dag.read_text(encoding="utf-8")
    etrangers = [nom for nom in noms_lus(texte) if not nom.startswith(PREFIXE)]
    assert not etrangers, f"{dag.name} lit des réglages hors du groupe g3 : {etrangers}"


@pytest.mark.parametrize("dag", _dags(), ids=lambda p: p.name)
def test_aucun_secret_affiche(dag):
    texte = dag.read_text(encoding="utf-8")
    assert not AFFICHAGE_SECRET.search(texte), f"{dag.name} affiche une valeur lue dans Airflow"
