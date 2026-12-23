#!/usr/bin/env bash
# infra/verifier_compose.sh — état de la plateforme WikiPulse locale (Docker Compose) en moins de 2 minutes
# (issue #30, étape 9.1). Lancé par ./verify.sh quand docker est disponible et GROUPE vide ; sur le
# serveur partagé DataPulse, ./verify.sh utilise sa version sans Docker (#95, #101).
#
# Usage : ./verify.sh  ou  bash infra/verifier_compose.sh  (sur la machine qui fait tourner Docker)
# Prérequis : docker (avec compose), python3.
# Code de retour : 0 si aucun contrôle n'est en échec [ KO ], 1 sinon. Les avertissements [ !! ]
# (service qui démarre, donnée un peu ancienne) ne changent pas le code de retour.
#
# Aucun secret n'est affiché : les mots de passe restent dans les conteneurs (variables d'environnement).

set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
export COMPOSE_PROFILES=tout

TOPIC="wiki.recentchange"
SEUIL_FRAICHEUR_MIN=5          # même seuil que le capteur de fraîcheur du streaming (#27)
DEBUT=$(date +%s)
NB_KO=0
NB_AVERT=0

ok()    { printf '  [ OK ] %s\n' "$*"; }
ko()    { printf '  [ KO ] %s\n' "$*"; NB_KO=$((NB_KO + 1)); }
avert() { printf '  [ !! ] %s\n' "$*"; NB_AVERT=$((NB_AVERT + 1)); }
titre() { printf '\n== %s\n' "$*"; }
actif() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = "true" ]; }
dexec() { timeout 30 docker exec "$@"; }

# Âge en minutes d'un horodatage ISO 8601 ou epoch en millisecondes.
age_min() {
    python3 -c '
import sys, datetime as d
v = sys.argv[1]
t = d.datetime.fromtimestamp(int(v) / 1000, d.timezone.utc) if v.isdigit() \
    else d.datetime.fromisoformat(v.replace("Z", "+00:00"))
print(int((d.datetime.now(d.timezone.utc) - t).total_seconds() // 60))' "$1"
}

for outil in docker python3; do
    command -v "$outil" >/dev/null || { echo "verify.sh : $outil est introuvable" >&2; exit 1; }
done

printf 'WikiPulse — vérification de la plateforme — %s\n' "$(date -u '+%Y-%m-%d %H:%M:%S UTC')"
printf 'Machine : %s (%s)\n' "$(hostname)" "$(uname -m)"

# ---------------------------------------------------------------------------------------------
titre "1. Services Docker"
# Tous les services du profil « tout ». Une tâche unique (hdfs-init, kafka-init…) terminée avec le
# code 0 est normale ; on la reconnaît à « restart: "no" » (règle §4.8 de infra/README.md). Un service
# permanent arrêté, même avec le code 0 (collecteur, producteur…), est une panne.
etats=$(docker compose ps -a --format '{{.Service}}|{{.State}}|{{.Health}}|{{.ExitCode}}' 2>/dev/null)
nb_actifs=0
services=$(docker compose config --services 2>/dev/null | sort)
[ -n "$services" ] || ko "docker compose config a échoué (fichier .env complet ?)"
taches_uniques=$(docker compose config --format json 2>/dev/null | python3 -c '
import json, sys
for nom, service in json.load(sys.stdin)["services"].items():
    if service.get("restart") == "no":
        print(nom)' 2>/dev/null)
for service in $services; do
    ligne=$(grep "^${service}|" <<<"$etats" | head -1)
    IFS='|' read -r _ etat sante code <<<"$ligne"
    case "$etat|$sante" in
        "|")                    ko "$service : absent (jamais démarré)" ;;
        running\|healthy|running\|) ok "$service : actif${sante:+ ($sante)}"; nb_actifs=$((nb_actifs + 1)) ;;
        running\|starting)      avert "$service : démarre encore" ;;
        running\|*)             ko "$service : actif mais $sante" ;;
        exited\|*)
            if [ "$code" = "0" ] && grep -qx "$service" <<<"$taches_uniques"; then
                ok "$service : tâche terminée (code 0)"
            else
                ko "$service : arrêté (code $code)"
            fi ;;
        *)                      ko "$service : $etat" ;;
    esac
done
printf '  -> %s service(s) actif(s)\n' "$nb_actifs"

# ---------------------------------------------------------------------------------------------
titre "2. Kafka : topic $TOPIC"
if actif wikipulse-kafka; then
    # Les outils Kafka lancés dans le conteneur prendraient sinon le tas du broker (512 Mo) et
    # pourraient dépasser le plafond mémoire du conteneur.
    kexec() { dexec -e KAFKA_HEAP_OPTS="-Xmx64m" wikipulse-kafka "$@"; }
    offsets=$(kexec /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
        --topic "$TOPIC" 2>/dev/null)
    if [ -z "$offsets" ]; then
        ko "topic $TOPIC introuvable"
    else
        # L'offset de fin ne diminue jamais : quand la rétention purge des messages, c'est l'offset
        # de début qui avance. Messages présents = fin - début, partition par partition.
        debuts=$(kexec /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
            --topic "$TOPIC" --time earliest 2>/dev/null)
        total=$(awk -F: 'NR == FNR {debut[$2] = $3; next} {s += $3 - debut[$2]} END {print s + 0}' \
            <(echo "$debuts") <(echo "$offsets"))
        ok "$(wc -l <<<"$offsets") partition(s), $total message(s) conservés (rétention 24 h)"
        dernier_ts=0
        dernier_cle=""
        while IFS=: read -r _ partition fin; do
            debut=$(awk -F: -v p="$partition" '$2 == p {print $3}' <<<"$debuts")
            [ "${fin:-0}" -gt "${debut:-0}" ] || continue     # partition vide (ou purgée)
            sortie=$(kexec /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
                --topic "$TOPIC" --partition "$partition" --offset $((fin - 1)) --max-messages 1 \
                --timeout-ms 10000 --formatter-property print.timestamp=true \
                --formatter-property print.key=true --formatter-property print.value=false \
                2>/dev/null | head -1)
            ts=$(grep -o 'CreateTime:[0-9]*' <<<"$sortie" | cut -d: -f2)
            if [ -n "$ts" ] && [ "$ts" -gt "$dernier_ts" ]; then
                dernier_ts=$ts
                dernier_cle=$(awk -F'\t' '{print $2}' <<<"$sortie")
            fi
        done <<<"$offsets"
        if [ "$dernier_ts" -gt 0 ]; then
            age=$(age_min "$dernier_ts")
            msg="dernier message : $(date -u -d "@$((dernier_ts / 1000))" '+%Y-%m-%d %H:%M:%S UTC') (il y a $age min, clé ${dernier_cle:-?})"
            if [ "$age" -lt "$SEUIL_FRAICHEUR_MIN" ]; then ok "$msg"; else avert "$msg : le producteur tourne-t-il ?"; fi
        else
            ko "aucun message lisible dans le topic"
        fi
    fi
else
    ko "conteneur wikipulse-kafka arrêté"
fi

# ---------------------------------------------------------------------------------------------
titre "3. Lakehouse Iceberg : lignes par zone"
# Nombre de lignes lu dans le résumé du dernier instantané de chaque table (catalogue REST) :
# instantané, sans démarrer Spark.
if actif wikipulse-iceberg-rest; then
    rest() { dexec wikipulse-iceberg-rest curl -fsS --max-time 20 "http://localhost:8181/v1/$1"; }
    for zone in bronze silver gold quarantine; do
        tables=$(rest "namespaces/$zone/tables" 2>/dev/null | python3 -c '
import json, sys
for t in json.load(sys.stdin).get("identifiers", []):
    print(t["name"])' 2>/dev/null)
        if [ -z "$tables" ]; then
            if [ "$zone" = quarantine ]; then ok "$zone : aucune table"; else ko "$zone : aucune table"; fi
            continue
        fi
        total_zone=0
        for table in $tables; do
            n=$(rest "namespaces/$zone/tables/$table?snapshots=refs" 2>/dev/null | python3 -c '
import json, sys
m = json.load(sys.stdin)["metadata"]
courant = m.get("current-snapshot-id")
snap = next((s for s in m.get("snapshots", []) if s["snapshot-id"] == courant), None)
print(snap["summary"].get("total-records", "?") if snap else 0)' 2>/dev/null || echo "?")
            printf '         %-34s %15s\n' "$zone.$table" "$n"
            [[ "$n" =~ ^[0-9]+$ ]] && total_zone=$((total_zone + n))
        done
        if [ "$total_zone" -gt 0 ] || [ "$zone" = quarantine ]; then
            ok "$zone : $total_zone ligne(s)"
        else
            ko "$zone : tables vides"
        fi
    done
else
    ko "conteneur wikipulse-iceberg-rest arrêté"
fi

# ---------------------------------------------------------------------------------------------
titre "4. Airflow : dernier run de chaque DAG"
if actif wikipulse-airflow-postgres; then
    runs=$(dexec wikipulse-airflow-postgres psql -U airflow -d airflow -AtF'|' -c "
        SELECT DISTINCT ON (r.dag_id) r.dag_id, r.state, r.run_id,
               to_char(r.start_date AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI'),
               COALESCE(to_char(r.end_date AT TIME ZONE 'UTC', 'HH24:MI'), '…'),
               CASE WHEN d.is_paused THEN 'en pause' ELSE 'actif' END
        FROM dag_run r JOIN dag d USING (dag_id)
        ORDER BY r.dag_id, r.start_date DESC NULLS LAST" 2>/dev/null)
    if [ -z "$runs" ]; then
        avert "aucun run enregistré"
    else
        while IFS='|' read -r dag etat run debut fin pause; do
            msg="$dag ($pause) : $etat — $run, $debut → $fin UTC"
            case "$etat" in
                success|running|queued) ok "$msg" ;;
                *)                      ko "$msg" ;;
            esac
        done <<<"$runs"
    fi
else
    ko "conteneur wikipulse-airflow-postgres arrêté"
fi

# ---------------------------------------------------------------------------------------------
titre "5. Restitution Elasticsearch : index et fraîcheur"
if actif wikipulse-elasticsearch; then
    # Le mot de passe reste dans le conteneur : '$ELASTIC_PASSWORD' est développé par son shell.
    # shellcheck disable=SC2016  # développé volontairement dans le conteneur
    es() { dexec wikipulse-elasticsearch sh -c \
        'curl -fsS --max-time 20 -u "elastic:$ELASTIC_PASSWORD" -H "Content-Type: application/json" "http://localhost:9200/$0" ${1:+-d "$1"}' "$@"; }
    index=$(es '_cat/indices/wikipulse-*?h=index,docs.count&s=index' 2>/dev/null)
    if [ -z "$index" ]; then
        ko "aucun index wikipulse-*"
    else
        ok "$(wc -l <<<"$index") index wikipulse-*"
        awk '{printf "         %-34s %15s docs\n", $1, $2}' <<<"$index"
    fi
    for famille in temps-reel croise; do
        dernier=$(es "wikipulse-$famille-*/_search" \
            '{"size":0,"aggs":{"m":{"max":{"field":"fenetre_fin"}}}}' 2>/dev/null | python3 -c '
import json, sys
print(json.load(sys.stdin)["aggregations"]["m"].get("value_as_string") or "")' 2>/dev/null)
        if [ -z "$dernier" ]; then
            ko "$famille : aucun document"
            continue
        fi
        age=$(age_min "$dernier")
        msg="$famille : dernière fenêtre terminée à $dernier (il y a $age min)"
        if [ "$age" -lt "$SEUIL_FRAICHEUR_MIN" ]; then ok "$msg"
        elif [ "$famille" = croise ]; then avert "$msg"     # calcul moins fréquent que le temps réel
        else ko "$msg : au-delà de $SEUIL_FRAICHEUR_MIN min"; fi
    done
else
    ko "conteneur wikipulse-elasticsearch arrêté"
fi

# ---------------------------------------------------------------------------------------------
titre "Bilan"
duree=$(( $(date +%s) - DEBUT ))
printf '  %s contrôle(s) en échec, %s avertissement(s), durée %s s\n' "$NB_KO" "$NB_AVERT" "$duree"
if [ "$NB_KO" -eq 0 ]; then
    echo "  PLATEFORME OPÉRATIONNELLE"
    exit 0
fi
echo "  PLATEFORME DÉGRADÉE : voir les lignes [ KO ] ci-dessus"
exit 1
