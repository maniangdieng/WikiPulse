#!/usr/bin/env bash
# Démarrage d'un rôle HDFS : demarrer.sh namenode | datanode
set -euo pipefail

role="${1:?usage : demarrer.sh namenode|datanode}"

# Utilisateur propriétaire des données du lac (docs/conventions.md §3)
proprietaire="${HDFS_PROPRIETAIRE:-wikipulse}"

initialiser_arborescence() {
  # Attend que le NameNode réponde et sorte du mode sans échec (le port RPC n'est pas encore
  # ouvert quand cette fonction démarre), puis crée les zones (idempotent : -mkdir -p).
  local essai
  for essai in $(seq 60); do
    hdfs dfsadmin -safemode wait >/dev/null 2>&1 && break
    if [ "$essai" -eq 60 ]; then
      echo "[demarrer] ÉCHEC : NameNode injoignable après 2 minutes, zones non créées" >&2
      return 1
    fi
    sleep 2
  done
  hdfs dfs -mkdir -p \
    /datalake/bronze/pageviews /datalake/bronze/recentchange \
    /datalake/silver /datalake/gold /datalake/quarantine /datalake/warehouse \
    /checkpoints /tmp
  hdfs dfs -chmod 1777 /tmp
  hdfs dfs -chown -R "$proprietaire:$proprietaire" /datalake /checkpoints
  hdfs dfs -chmod 755 /datalake /checkpoints
  # Flux brut avec pseudonymes en clair : réservé au propriétaire (CONTRIBUTING.md §9)
  hdfs dfs -chmod 700 /datalake/bronze/recentchange
  echo "[demarrer] arborescence /datalake prête (propriétaire : $proprietaire)"
}

case "$role" in
  namenode)
    if [ ! -f /data/namenode/current/VERSION ]; then
      echo "[demarrer] premier lancement : formatage du NameNode"
      hdfs namenode -format -nonInteractive -clusterId wikipulse
    fi
    initialiser_arborescence &
    exec hdfs namenode
    ;;
  datanode)
    exec hdfs datanode
    ;;
  *)
    exec "$@"
    ;;
esac
