#!/usr/bin/env bash
# Importe le tableau de bord dans Kibana et crée le compte correcteur en lecture seule (#28).
# Usage, depuis la racine du dépôt, Elasticsearch et Kibana démarrés : bash dashboard/importer.sh
# Idempotent : relancer écrase les objets (même identifiants) et remet à jour le rôle et le compte.
set -euo pipefail

racine="$(cd "$(dirname "$0")/.." && pwd)"
if [ -f "$racine/.env" ]; then
  set -a
  . "$racine/.env"
  set +a
fi

ES_URL="${ELASTICSEARCH_URL_LOCAL:-http://localhost:9200}"
KIBANA_URL="${KIBANA_URL_LOCAL:-http://localhost:5601}"
: "${ELASTIC_PASSWORD:?à renseigner dans .env}"
: "${KIBANA_GRADER_PASSWORD:?à renseigner dans .env}"

echo "Attente de Kibana…"
for _ in $(seq 1 30); do
  code="$(curl -s -o /dev/null -w '%{http_code}' -u "elastic:${ELASTIC_PASSWORD}" "${KIBANA_URL}/api/status" || true)"
  [ "$code" = "200" ] && break
  sleep 5
done
[ "$code" = "200" ] || { echo "Kibana ne répond pas (code $code)" >&2; exit 1; }

# Rôle : lecture des index wikipulse-* (des comptages, aucun identifiant d'utilisateur) et accès
# en lecture seule aux tableaux de bord et aux visualisations de l'espace par défaut.
curl -fsS -u "elastic:${ELASTIC_PASSWORD}" -X PUT -H 'Content-Type: application/json' \
  "${ES_URL}/_security/role/wikipulse_lecteur" --data-binary @- <<JSON
{
  "indices": [{ "names": ["wikipulse-*"], "privileges": ["read", "view_index_metadata"] }],
  "applications": [{
    "application": "kibana-.kibana",
    "privileges": ["feature_dashboard.read", "feature_visualize.read"],
    "resources": ["space:default"]
  }]
}
JSON
echo

# Compte correcteur : mot de passe lu dans .env (jamais dans le dépôt)
curl -fsS -u "elastic:${ELASTIC_PASSWORD}" -X PUT -H 'Content-Type: application/json' \
  "${ES_URL}/_security/user/correcteur" --data-binary @- <<JSON
{ "password": "${KIBANA_GRADER_PASSWORD}", "roles": ["wikipulse_lecteur"], "full_name": "Compte correcteur (lecture seule)" }
JSON
echo

curl -fsS -u "elastic:${ELASTIC_PASSWORD}" -X POST -H 'kbn-xsrf: true' \
  "${KIBANA_URL}/api/saved_objects/_import?overwrite=true" \
  -F "file=@${racine}/dashboard/kibana_export.ndjson"
echo
echo "Terminé : ${KIBANA_URL}/app/dashboards (tableau « WikiPulse : activité de Wikipédia »)."
