#!/usr/bin/env bash
# Installe les modèles d'index Elasticsearch : un fichier JSON par famille dans serving/templates/.
# Usage, depuis la racine du dépôt : bash serving/installer_modeles.sh
set -euo pipefail

racine="$(cd "$(dirname "$0")/.." && pwd)"

# Charge les mots de passe du fichier .env
if [ -f "$racine/.env" ]; then
  set -a
  . "$racine/.env"
  set +a
fi

ES_URL="${ELASTICSEARCH_URL_LOCAL:-http://localhost:9200}"
: "${ELASTIC_PASSWORD:?à renseigner dans .env}"

for fichier in "$racine"/serving/templates/*.json; do
  nom="wikipulse-$(basename "$fichier" .json)"
  echo "Installation du modèle $nom"
  curl -fsS -u "elastic:${ELASTIC_PASSWORD}" -X PUT -H 'Content-Type: application/json' \
    "${ES_URL}/_index_template/${nom}" --data-binary "@${fichier}"
  echo
done
echo "Terminé."
