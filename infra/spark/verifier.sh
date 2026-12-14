#!/usr/bin/env bash
# Critères d'acceptation de #5. Prérequis : profils « stockage » et « calcul » démarrés.
set -euo pipefail
cd "$(dirname "$0")/../.."
export COMPOSE_PROFILES=stockage,calcul

spark() { docker compose exec -T spark-worker "/opt/spark/bin/$@"; }

echo "1. spark-submit du job de test"
spark spark-submit /opt/wikipulse/infra/spark/job_test.py

echo "2. SHOW NAMESPACES IN lake"
spark spark-sql -e "SHOW NAMESPACES IN lake" | grep -x test

echo "3. Fichiers de la table dans HDFS"
docker compose exec -T namenode hdfs dfs -ls -R /datalake/warehouse/test/ping | grep -E '\.parquet$'

echo "4. Aucun bloc sous-répliqué (métadonnées comprises)"
docker compose exec -T namenode hdfs fsck /datalake/warehouse | grep -E 'Under-replicated blocks:[[:space:]]+0 '

echo "5. Suppression"
spark spark-sql -e "DROP TABLE lake.test.ping PURGE; DROP NAMESPACE lake.test"
echo "OK : critères d'acceptation de #5 vérifiés"
