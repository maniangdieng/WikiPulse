"""Les DAG ne lisent que les variables et connexions Airflow du groupe g3 (conventions DataPulse, §4).

Airflow est partagé par six groupes : lire une variable ou une connexion d'un autre groupe est une fraude.
Le test lit les DAG sans Airflow, avec le module ast :
- appels Python : Variable.get("x") ou Variable.get(key="x"), get_connection("x") ou
  get_connection(conn_id="x") ;
- gabarits Jinja dans les chaînes : {{ var.value.x }}, {{ var.value['x'] }}, {{ var.json.x }}, {{ conn.x }}.
Il refuse aussi l'affichage (print, journal) d'une valeur lue dans Airflow, directement ou par une variable.
"""

import ast
import re
from pathlib import Path

import pytest

DOSSIER_DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"
PREFIXE = "g3_"

GABARIT = re.compile(r"\{\{(.*?)\}\}", re.S)
MOTIFS_JINJA = (
    re.compile(r"\bvar\.(?:value|json)\.(?!get\b)([A-Za-z0-9_]+)"),
    re.compile(r"\bvar\.(?:value|json)(?:\.get\(|\[)\s*[\"']([^\"']+)[\"']"),
    re.compile(r"\bconn\.([A-Za-z0-9_]+)"),
    re.compile(r"\bconn\[\s*[\"']([^\"']+)[\"']"),
)
LECTURES = {"get": "key", "get_connection": "conn_id"}  # méthode -> nom du paramètre
AFFICHAGES = {"print", "debug", "info", "warning", "error", "exception", "critical", "log"}


def _nom_lu(appel: ast.Call) -> str | None:
    """Nom passé à Variable.get ou get_connection, si l'appel en est un."""
    f = appel.func
    if not isinstance(f, ast.Attribute) or f.attr not in LECTURES:
        return None
    if f.attr == "get" and not (isinstance(f.value, ast.Name) and f.value.id == "Variable"):
        return None
    valeurs = list(appel.args[:1]) + [k.value for k in appel.keywords if k.arg == LECTURES[f.attr]]
    if not valeurs:
        return None
    v = valeurs[0]
    if isinstance(v, ast.Constant) and isinstance(v.value, str):
        return v.value
    return "<nom calculé>"  # f-string, variable : refusé, le nom doit se lire dans le dépôt


def _est_affichage(appel: ast.Call) -> bool:
    f = appel.func
    nom = f.id if isinstance(f, ast.Name) else f.attr if isinstance(f, ast.Attribute) else ""
    return nom in AFFICHAGES


def analyser(texte: str) -> tuple[list[str], list[int]]:
    """(noms de variables et connexions lus, lignes qui affichent une valeur lue dans Airflow)."""
    arbre = ast.parse(texte)
    noms: list[str] = []
    secrets: set[str] = set()  # variables Python qui contiennent une valeur lue dans Airflow
    for noeud in ast.walk(arbre):
        if isinstance(noeud, ast.Call) and (nom := _nom_lu(noeud)) is not None:
            noms.append(nom)
        elif isinstance(noeud, ast.Constant) and isinstance(noeud.value, str):
            for bloc in GABARIT.findall(noeud.value):
                noms += [n for motif in MOTIFS_JINJA for n in motif.findall(bloc)]
        if isinstance(noeud, ast.Assign) and isinstance(noeud.value, ast.Call) and _nom_lu(noeud.value):
            secrets |= {cible.id for cible in noeud.targets if isinstance(cible, ast.Name)}

    affichages = set()
    for noeud in ast.walk(arbre):
        if not (isinstance(noeud, ast.Call) and _est_affichage(noeud)):
            continue
        for arg in [*noeud.args, *(k.value for k in noeud.keywords)]:
            for sous in ast.walk(arg):
                lu = isinstance(sous, ast.Call) and _nom_lu(sous) is not None
                if lu or (isinstance(sous, ast.Name) and sous.id in secrets):
                    affichages.add(noeud.lineno)
    return noms, sorted(affichages)


def _dags() -> list[Path]:
    return sorted(DOSSIER_DAGS.glob("*.py"))


def test_reperage_des_noms():
    texte = """
sel = Variable.get("g3_hash_salt")
autre = Variable.get(key="g1_x")
c = BaseHook.get_connection(conn_id="g2_mongodb")
env_vars = {"A": "{{ var.value.g3_hash_salt }}", "B": "{{ var.value['g4_x'] }}", "C": "{{ var.json.g5_y }}"}
mdp = "{{ conn.g3_elasticsearch.password }}"
conn.execute("SELECT 1")
conn.close()
"""
    noms, _ = analyser(texte)
    attendus = ["g3_hash_salt", "g1_x", "g2_mongodb", "g3_hash_salt", "g4_x", "g5_y", "g3_elasticsearch"]
    assert sorted(noms) == sorted(attendus)


def test_nom_calcule_refuse():
    noms, _ = analyser('Variable.get(f"{groupe}_hash_salt")')
    assert noms == ["<nom calculé>"]


def test_reperage_des_affichages():
    texte = """
v = Variable.get("g3_hash_salt")
print(v)
log.info("sel : %s", Variable.get("g3_hash_salt"))
c = BaseHook.get_connection("g3_elasticsearch")
logging.warning(c.password)
log.info("tâche %s", ti.task_id)
print(f"sel={v}")
"""
    assert analyser(texte)[1] == [3, 4, 6, 8]


@pytest.mark.parametrize("dag", _dags(), ids=lambda p: p.name)
def test_seulement_les_reglages_du_groupe(dag):
    noms, _ = analyser(dag.read_text(encoding="utf-8"))
    etrangers = [nom for nom in noms if not nom.startswith(PREFIXE)]
    assert not etrangers, f"{dag.name} lit des réglages hors du groupe g3 : {etrangers}"


@pytest.mark.parametrize("dag", _dags(), ids=lambda p: p.name)
def test_aucun_secret_affiche(dag):
    _, lignes = analyser(dag.read_text(encoding="utf-8"))
    assert not lignes, f"{dag.name} affiche une valeur lue dans Airflow (lignes {lignes})"
