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

ES_URL="${ELASTICSEARCH_URL_LOCAL:-${ELASTICSEARCH_URL:-http://localhost:9200}}"

# Mêmes règles que common/config.py (#95) : sans GROUPE, index wikipulse-* et compte elastic ;
# avec GROUPE=g3 (serveur DataPulse), index g3-* et compte g3.
GROUPE="${GROUPE:-}"
PREFIXE="${ES_INDEX_PREFIX:-${GROUPE:+${GROUPE}-}}"
PREFIXE="${PREFIXE:-wikipulse-}"
ES_USER="${ES_USERNAME:-${ELASTIC_USER:-${GROUPE:-elastic}}}"
ES_MDP="${ES_PASSWORD:-${ELASTIC_PASSWORD:-}}"
: "${ES_MDP:?ES_PASSWORD (serveur) ou ELASTIC_PASSWORD (.env) à renseigner}"

for fichier in "$racine"/serving/templates/*.json; do
  nom="${PREFIXE}$(basename "$fichier" .json)"
  echo "Installation du modèle $nom"
  # Les fichiers sont écrits avec le préfixe wikipulse- (motif d'index et alias) : on le remplace.
  sed "s/\"wikipulse-/\"${PREFIXE}/g" "$fichier" |
    curl -fsS -u "${ES_USER}:${ES_MDP}" -X PUT -H 'Content-Type: application/json' \
      "${ES_URL}/_index_template/${nom}" --data-binary @-
  echo
done
echo "Terminé."
