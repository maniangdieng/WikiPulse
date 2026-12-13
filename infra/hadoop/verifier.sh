#!/usr/bin/env bash
# Critères d'acceptation de #3 : zones présentes, écriture puis relecture depuis un autre conteneur.
# Usage (racine du dépôt, HDFS démarré) : ./infra/hadoop/verifier.sh
set -euo pipefail

utilisateur="${HADOOP_USER_NAME:-wikipulse}"
fichier="/tmp/verification-hdfs-$$.txt"
contenu="wikipulse $(date -u +%Y-%m-%dT%H:%M:%SZ)"

# hdfs-init appartient au profil stockage : sans profil, docker compose ne le voit pas
export COMPOSE_PROFILES="${COMPOSE_PROFILES:-stockage}"

dc() { docker compose exec -T -e HADOOP_USER_NAME="$utilisateur" "$@"; }

echo "1. Zones du lac (créées par le service hdfs-init)"
# Attend la fin du conteneur, puis lit son code de sortie (0 si les zones sont prêtes)
docker compose wait hdfs-init >/dev/null || true
code=$(docker inspect -f '{{.State.ExitCode}}' "$(docker compose ps -a -q hdfs-init)")
[ "$code" = "0" ] || { echo "ÉCHEC : hdfs-init a échoué (code $code), voir docker compose logs hdfs-init" >&2; exit 1; }
zones=$(dc namenode hdfs dfs -ls /datalake | awk '{print $NF}' | grep '^/datalake/' | sort | tr '\n' ' ')
echo "   $zones"
for zone in bronze silver gold quarantine warehouse; do
  [[ " $zones " == *" /datalake/$zone "* ]] || { echo "ÉCHEC : /datalake/$zone absent" >&2; exit 1; }
done
dc namenode hdfs dfs -test -d /checkpoints || { echo "ÉCHEC : /checkpoints absent" >&2; exit 1; }

echo "2. Écriture depuis le conteneur datanode"
echo "$contenu" | dc datanode hdfs dfs -put -f - "$fichier"

echo "3. Relecture depuis le conteneur namenode"
relu=$(dc namenode hdfs dfs -cat "$fichier")
dc namenode hdfs dfs -rm -skipTrash -f "$fichier" >/dev/null
[ "$relu" = "$contenu" ] || { echo "ÉCHEC : relu « $relu », attendu « $contenu »" >&2; exit 1; }

echo "4. DataNode enregistré auprès du NameNode"
docker compose exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep -E "^Live datanodes \(1\)" >/dev/null \
  || { echo "ÉCHEC : le DataNode n'est pas enregistré" >&2; exit 1; }

echo "HDFS OK"
