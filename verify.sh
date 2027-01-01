#!/usr/bin/env bash
# verify.sh — état de la plateforme WikiPulse en moins de 2 minutes (issue #30, étape 9.1)
#
# Deux modes, choisis automatiquement :
#   - sur nos postes (docker disponible, GROUPE vide) : plateforme Docker Compose locale,
#     voir infra/verifier_compose.sh ;
#   - sur le serveur partagé DataPulse (#95, #101), dans un terminal JupyterLab, sans docker :
#     les services sont joints par leur nom (namenode, kafka, elasticsearch, Airflow…).
#
# Usage, depuis la racine du dépôt cloné : ./verify.sh
# Variables (exportées dans le terminal, ou dans un fichier .env non suivi par Git) :
#   GROUPE            g3 par défaut en mode serveur
#   ES_PASSWORD       mot de passe du compte Elasticsearch du groupe (donné par l'enseignante)
#   AIRFLOW_USER, AIRFLOW_PASSWORD   compte Airflow du groupe ; AIRFLOW_URL si l'adresse par défaut
#                     ne répond pas ; WEBHDFS_URL de même
#   ICEBERG_WAREHOUSE entrepôt Iceberg du serveur sur HDFS (/warehouse par défaut)
#   CA_PLATEFORME     certificat racine de la plateforme, si une adresse est en https
# Code de retour : 0 si aucun contrôle n'est en échec [ KO ], 1 sinon. En mode serveur, un contrôle
# impossible (service injoignable, mot de passe absent, zone ou table vide, DAG jamais lancé) compte
# en échec : un code 0 signifie que l'essentiel a vraiment été vérifié. Les avertissements [ !! ]
# (quarantaine vide, indicateurs croisés en retard, run en file d'attente) ne changent pas le code.
# Aucun secret n'est affiché.

set -uo pipefail
cd "$(dirname "$0")" || exit 1
# .env est lu ligne à ligne, sans être exécuté par bash : une valeur qui contient « $ » reste telle
# quelle, et une variable déjà exportée dans le terminal garde la priorité.
if [ -f .env ]; then
    while IFS= read -r ligne || [ -n "$ligne" ]; do
        ligne="${ligne%$'\r'}"
        case "$ligne" in '' | '#'*) continue ;; esac
        cle="${ligne%%=*}"
        valeur="${ligne#*=}"
        [[ "$cle" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || continue
        [ -n "${!cle+x}" ] && continue
        if [[ "$valeur" =~ ^\'(.*)\'$ || "$valeur" =~ ^\"(.*)\"$ ]]; then
            valeur="${BASH_REMATCH[1]}"
        fi
        export "$cle=$valeur"
    done < .env
fi

if [ -z "${GROUPE:-}" ] && command -v docker >/dev/null 2>&1; then
    exec bash infra/verifier_compose.sh "$@"
fi

export GROUPE="${GROUPE:-g3}"
command -v python3 >/dev/null || { echo "verify.sh : python3 est introuvable" >&2; exit 1; }
PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}" exec python3 - "$@" <<'PY'
"""Mode serveur DataPulse : HDFS, Kafka, Iceberg, Airflow, Elasticsearch, joints par leur nom."""

import base64
import json
import os
import socket
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from common.config import ZONES, _chemin_hdfs, charger_config, topic_recentchange

SEUIL_FRAICHEUR_MIN = 5  # même seuil que le capteur de fraîcheur du streaming (#27)
DELAI = 15  # secondes au plus par appel réseau : le total reste sous 2 minutes
cfg = charger_config()
G = cfg.groupe
debut = time.monotonic()
bilan = {"ko": 0, "avert": 0}


def ok(texte):
    print(f"  [ OK ] {texte}")


def ko(texte):
    print(f"  [ KO ] {texte}")
    bilan["ko"] += 1


def avert(texte):
    print(f"  [ !! ] {texte}")
    bilan["avert"] += 1


def titre(texte):
    print(f"\n== {texte}")


def age_min(horodatage):
    """Âge en minutes d'un horodatage ISO 8601 ou d'un epoch en millisecondes."""
    if isinstance(horodatage, (int, float)):
        t = datetime.fromtimestamp(horodatage / 1000, timezone.utc)
    else:
        t = datetime.fromisoformat(str(horodatage).replace("Z", "+00:00"))
        t = t if t.tzinfo else t.replace(tzinfo=timezone.utc)
    return int((datetime.now(timezone.utc) - t).total_seconds() // 60)


def http(url, *, methode="GET", corps=None, auth=None, jeton=None):
    """Requête HTTP ; renvoie le JSON décodé. auth=(utilisateur, mot de passe) ou jeton Bearer."""
    entetes = {"Accept": "application/json"}
    donnees = None
    if corps is not None:
        donnees = json.dumps(corps).encode()
        entetes["Content-Type"] = "application/json"
    if auth:
        entetes["Authorization"] = "Basic " + base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode()
    if jeton:
        entetes["Authorization"] = f"Bearer {jeton}"
    requete = urllib.request.Request(url, data=donnees, headers=entetes, method=methode)
    # HTTPS de la plateforme : certificat racine téléchargé depuis sa page d'accueil (CA_PLATEFORME).
    contexte = ssl.create_default_context(cafile=os.environ.get("CA_PLATEFORME") or None)
    with urllib.request.urlopen(requete, timeout=DELAI, context=contexte) as reponse:
        texte = reponse.read().decode()
    return json.loads(texte) if texte else {}


def raison(erreur):
    if isinstance(erreur, urllib.error.HTTPError):
        return f"HTTP {erreur.code}"
    return type(erreur).__name__ + (f" ({erreur.reason})" if hasattr(erreur, "reason") else "")


print(f"WikiPulse — vérification sur le serveur DataPulse — {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC")
print(f"Groupe : {G} · machine : {socket.gethostname()}")

# ---------------------------------------------------------------------------------------------
titre("1. HDFS")
webhdfs = os.environ.get("WEBHDFS_URL", "http://namenode:9870").rstrip("/")
utilisateur_hdfs = os.environ.get("HADOOP_USER_NAME", G)
# Sur le serveur, le catalogue lake range ses tables dans /warehouse/<espace>/<table>, hors de /datalake/g3 :
# bronze contient les fichiers bruts, silver et gold sont les tables Iceberg.
entrepot = _chemin_hdfs(os.environ.get("ICEBERG_WAREHOUSE", "/warehouse"))


def hdfs(chemin, operation):
    """Lecture par WebHDFS (le NameNode redirige vers le DataNode pour OPEN)."""
    return http(f"{webhdfs}/webhdfs/v1{chemin}?op={operation}&user.name={urllib.parse.quote(utilisateur_hdfs)}")


for chemin in (
    f"{cfg.datalake_root}/bronze",
    f"{entrepot}/{cfg.iceberg_prefixe}silver",
    f"{entrepot}/{cfg.iceberg_prefixe}gold",
):
    try:
        resume = hdfs(chemin, "GETCONTENTSUMMARY")["ContentSummary"]
        taille = resume["length"] / 1024**2
        texte = f"{chemin} : {resume['fileCount']} fichier(s), {taille:,.1f} Mo".replace(",", " ")
        (ok if resume["fileCount"] else ko)(texte + ("" if resume["fileCount"] else " (zone vide)"))
    except urllib.error.HTTPError as erreur:
        ko(f"{chemin} : {raison(erreur)}" + (" (zone absente)" if erreur.code == 404 else ""))
    except Exception as erreur:  # noqa: BLE001 : on signale toute panne sans arrêter la vérification
        ko(f"{chemin} : NameNode injoignable ({raison(erreur)})")
        break

# ---------------------------------------------------------------------------------------------
topic = topic_recentchange()
titre(f"2. Kafka : topic {topic}")
try:
    from confluent_kafka import Consumer, TopicPartition
except ImportError:
    Consumer = None
    ko("confluent-kafka absent de ce Python : Kafka non vérifié (utiliser le noyau Python de la plateforme)")
if Consumer:
    consommateur = Consumer(
        {
            "bootstrap.servers": cfg.kafka_bootstrap,
            "group.id": f"{G}-verify",
            "enable.auto.commit": False,
            "socket.timeout.ms": DELAI * 1000,
        }
    )
    try:
        # Sans nom de topic : liste les topics existants sans risquer de créer celui qu'on contrôle
        # (création automatique de Kafka).
        meta = consommateur.list_topics(timeout=DELAI)
        partitions = sorted(meta.topics[topic].partitions) if topic in meta.topics else []
        if not partitions or meta.topics[topic].error:
            ko(f"topic {topic} introuvable")
        else:
            total, dernier = 0, None
            for p in partitions:
                bas, haut = consommateur.get_watermark_offsets(TopicPartition(topic, p), timeout=DELAI)
                total += max(haut - bas, 0)  # messages encore présents (après rétention)
                if haut > bas:
                    consommateur.assign([TopicPartition(topic, p, haut - 1)])
                    message = consommateur.poll(DELAI)
                    if message is not None and not message.error():
                        horodatage = message.timestamp()[1]
                        if dernier is None or horodatage > dernier[0]:
                            dernier = (horodatage, p, (message.key() or b"").decode(errors="replace"))
            ok(f"{len(partitions)} partition(s), {total} message(s) présents")
            if dernier is None:
                ko("aucun message lisible : le producteur tourne-t-il ?")
            else:
                age = age_min(dernier[0])
                texte = f"dernier message il y a {age} min (partition {dernier[1]}, clé {dernier[2]})"
                (ok if age <= SEUIL_FRAICHEUR_MIN else ko)(texte)
    except Exception as erreur:  # noqa: BLE001
        ko(f"Kafka injoignable sur {cfg.kafka_bootstrap} ({erreur})")
    finally:
        consommateur.close()

# ---------------------------------------------------------------------------------------------
titre(f"3. Iceberg : tables {cfg.espace('bronze').rsplit('.', 1)[0]}.{cfg.iceberg_prefixe}*")
# Catalogue de type « hadoop » : version-hint.text donne le numéro du dernier vN.metadata.json, dont
# l'instantané courant résume le nombre de lignes. Lu sur HDFS, sans démarrer Spark.
# Tables vides par choix : le serveur n'archive pas le flux brut, qui contient les pseudonymes (#96).
VIDES_ATTENDUES = {"bronze.recentchange"}
for zone in ZONES:
    if zone == "quarantine":
        continue  # serveur : les tables *_quarantaine sont listées avec silver
    espace = f"{cfg.iceberg_prefixe}{zone}"
    try:
        dossiers = hdfs(f"{entrepot}/{espace}", "LISTSTATUS")["FileStatuses"]["FileStatus"]
    except Exception as erreur:  # noqa: BLE001
        ko(f"{espace} : illisible dans {entrepot} ({raison(erreur)})")
        continue
    if not dossiers:
        ko(f"{espace} : aucune table")
    for table in sorted(d["pathSuffix"] for d in dossiers if d["type"] == "DIRECTORY"):
        metadonnees = f"{entrepot}/{espace}/{table}/metadata"
        try:
            version = hdfs(f"{metadonnees}/version-hint.text", "OPEN")
            meta = hdfs(f"{metadonnees}/v{version}.metadata.json", "OPEN")
        except Exception as erreur:  # noqa: BLE001
            ko(f"{espace}.{table} : métadonnées illisibles ({raison(erreur)})")
            continue
        courant = meta.get("current-snapshot-id")
        instantane = next((s for s in meta.get("snapshots", []) if s["snapshot-id"] == courant), None)
        lignes = int(instantane["summary"].get("total-records", 0)) if instantane else 0
        texte = f"{espace}.{table} : {lignes:,} ligne(s)".replace(",", " ")
        if lignes:
            ok(texte)
        elif table.endswith("_quarantaine"):
            avert(f"{texte} : aucun rejet")
        elif f"{zone}.{table}" in VIDES_ATTENDUES:
            avert(f"{texte} : flux brut non archivé sur le serveur, par choix")
        else:
            ko(texte)

# ---------------------------------------------------------------------------------------------
titre(f"4. Airflow : DAG {G}_*")
airflow = os.environ.get("AIRFLOW_URL", "http://airflow-apiserver:8080/airflow").rstrip("/")
compte = (os.environ.get("AIRFLOW_USER", G), os.environ.get("AIRFLOW_PASSWORD", ""))
if not compte[1]:
    ko("AIRFLOW_PASSWORD non défini : Airflow non vérifié")
else:
    try:
        jeton = http(f"{airflow}/auth/token", methode="POST", corps={"username": compte[0], "password": compte[1]})
        jeton = jeton["access_token"]
        dags = http(f"{airflow}/api/v2/dags?dag_id_pattern={G}_&limit=100", jeton=jeton).get("dags", [])
        dags = [d for d in dags if d["dag_id"].startswith(f"{G}_")]
        if not dags:
            ko(f"aucun DAG {G}_* chargé (erreurs d'import ?)")
        for dag in sorted(dags, key=lambda d: d["dag_id"]):
            runs = http(
                f"{airflow}/api/v2/dags/{dag['dag_id']}/dagRuns?order_by=-start_date&limit=1", jeton=jeton
            ).get("dag_runs", [])
            pause = " (en pause)" if dag.get("is_paused") else ""
            if not runs:
                ko(f"{dag['dag_id']}{pause} : aucun run")
                continue
            run = runs[0]
            quand = run.get("logical_date") or run.get("run_after")
            texte = f"{dag['dag_id']}{pause} : dernier run {run['state']} ({quand})"
            {"success": ok, "running": ok, "queued": avert}.get(run["state"], ko)(texte)
    except Exception as erreur:  # noqa: BLE001
        ko(f"Airflow injoignable ou refus sur {airflow} ({raison(erreur)})")

# ---------------------------------------------------------------------------------------------
titre(f"5. Elasticsearch : index {cfg.prefixe_index}*")
es = cfg.elasticsearch_url.rstrip("/")
try:
    identifiants = cfg.identifiants_es()
except RuntimeError as erreur:
    identifiants = None
    ko(f"{erreur} : Elasticsearch non vérifié")
if identifiants:
    try:
        # _cat/indices demande un droit sur le cluster que le compte du groupe n'a pas (HTTP 403) :
        # on compte les documents par index avec une recherche.
        reponse = http(
            f"{es}/{cfg.prefixe_index}*/_search",
            methode="POST",
            corps={
                "size": 0,
                "track_total_hits": True,
                "aggs": {"index": {"terms": {"field": "_index", "size": 100, "order": {"_key": "asc"}}}},
            },
            auth=identifiants,
        )
        index = reponse.get("aggregations", {}).get("index", {}).get("buckets", [])
        if not index:
            ko(f"aucun document dans {cfg.prefixe_index}*")
        for i in index:
            ok(f"{i['key']} : {i['doc_count']:,} document(s)".replace(",", " "))
        for famille, grave in (("temps-reel", True), ("croise", False)):
            reponse = http(
                f"{es}/{cfg.alias_es(famille)}*/_search?ignore_unavailable=true",
                methode="POST",
                corps={"size": 0, "aggs": {"fin": {"max": {"field": "fenetre_fin"}}}},
                auth=identifiants,
            )
            valeur = reponse.get("aggregations", {}).get("fin", {}).get("value_as_string")
            if not valeur:
                (ko if grave else avert)(f"{cfg.alias_es(famille)} : aucun document")
                continue
            age = age_min(valeur)
            texte = f"{cfg.alias_es(famille)} : dernière fenêtre terminée il y a {age} min"
            (ok if age <= SEUIL_FRAICHEUR_MIN else (ko if grave else avert))(texte)
    except Exception as erreur:  # noqa: BLE001
        ko(f"Elasticsearch injoignable ou refus sur {es} ({raison(erreur)})")

# ---------------------------------------------------------------------------------------------
duree = time.monotonic() - debut
print(f"\n== Résumé : {bilan['ko']} échec(s), {bilan['avert']} avertissement(s), {duree:.0f} s")
sys.exit(1 if bilan["ko"] else 0)
PY
