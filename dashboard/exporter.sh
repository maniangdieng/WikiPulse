#!/usr/bin/env bash
# Exporte le tableau de bord depuis Kibana vers dashboard/kibana_export.ndjson (#28).
# À utiliser après un réglage fait dans l'interface, puis commiter le fichier.
# Usage, depuis la racine du dépôt : bash dashboard/exporter.sh
set -euo pipefail

racine="$(cd "$(dirname "$0")/.." && pwd)"
if [ -f "$racine/.env" ]; then
  set -a
  . "$racine/.env"
  set +a
fi
KIBANA_URL="${KIBANA_URL_LOCAL:-http://localhost:5601}"
: "${ELASTIC_PASSWORD:?à renseigner dans .env}"

curl -fsS -u "elastic:${ELASTIC_PASSWORD}" -X POST -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
  "${KIBANA_URL}/api/saved_objects/_export" \
  -d '{"type": ["dashboard"], "includeReferencesDeep": true, "excludeExportDetails": true}' \
  -o "${racine}/dashboard/kibana_export.ndjson"
echo "Export écrit : dashboard/kibana_export.ndjson ($(wc -l < "${racine}/dashboard/kibana_export.ndjson") objets)"
