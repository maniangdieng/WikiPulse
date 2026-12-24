#!/usr/bin/env bash
# Importe le tableau de bord dans Kibana et crée le compte correcteur en lecture seule (#28).
# Usage, depuis la racine du dépôt, Elasticsearch et Kibana démarrés : bash dashboard/importer.sh
# Idempotent : relancer écrase les objets (même identifiants) et remet à jour le rôle et le compte.
set -euo pipefail

racine="$(cd "$(dirname "$0")/.." && pwd)"
fichier_env="${ENV_FILE:-$racine/.env}"   # ENV_FILE : pour les tests
# .env peut contenir « GROUPE= » (modèle .env.example) : la valeur de la ligne de commande doit gagner.
groupe_cli="${GROUPE:-}"
if [ -f "$fichier_env" ]; then
  set -a
  . "$fichier_env"
  set +a
fi
GROUPE="${groupe_cli:-${GROUPE:-}}"

# Serveur partagé DataPulse (#99) : pas de droits d'administration, donc ni rôle ni compte à créer ;
# on importe seulement dans l'espace du groupe avec un compte g3eM.
#   GROUPE=g3 KIBANA_USER=g3eM KIBANA_PASSWORD=... bash dashboard/importer.sh
if [ -n "${GROUPE:-}" ]; then
  : "${KIBANA_USER:?compte du serveur (g3e1 à g3e4)}"
  : "${KIBANA_PASSWORD:?mot de passe de ce compte}"
  base="${KIBANA_URL_SERVEUR:-https://10.158.31.80/kibana}/s/${GROUPE}"
  tls=()
  # Certificat auto-signé : à n'activer que si curl le refuse.
  [ "${KIBANA_INSECURE:-}" = "1" ] && tls=(--insecure)
  export_groupe="$(mktemp)"
  trap 'rm -f "$export_groupe"' EXIT
  GROUPE="$GROUPE" python3 "$racine/dashboard/generer_export.py" --sortie "$export_groupe"
  reponse="$(curl -fsS ${tls[@]+"${tls[@]}"} -u "${KIBANA_USER}:${KIBANA_PASSWORD}" -X POST -H 'kbn-xsrf: true' \
    "${base}/api/saved_objects/_import?overwrite=true" \
    -F "file=@${export_groupe};filename=kibana_export.ndjson")"
  echo "$reponse"
  # Kibana répond 200 même si des objets sont refusés.
  case "$reponse" in
    *'"success":true'*) echo "Terminé : ${base}/app/dashboards" ;;
    *) echo "Import incomplet : voir la réponse ci-dessus." >&2; exit 1 ;;
  esac
  exit 0
fi

ES_URL="${ELASTICSEARCH_URL_LOCAL:-http://localhost:9200}"
KIBANA_URL="${KIBANA_URL_LOCAL:-http://localhost:5601}"
: "${ELASTIC_PASSWORD:?à renseigner dans .env}"
: "${KIBANA_GRADER_PASSWORD:?à renseigner dans .env}"

# Le compte correcteur est joignable depuis Internet une fois la plateforme en ligne : pas de mot de passe
# d'exemple (.env.example contient « changeme ») ni de mot de passe trop court.
if [ "${KIBANA_GRADER_PASSWORD,,}" = "changeme" ] || [ "${#KIBANA_GRADER_PASSWORD}" -lt 8 ]; then
  echo "KIBANA_GRADER_PASSWORD refusé : valeur d'exemple (changeme) ou moins de 8 caractères. Choisir un vrai mot de passe dans .env." >&2
  exit 1
fi
export KIBANA_GRADER_PASSWORD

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

# Compte correcteur : mot de passe lu dans .env (jamais dans le dépôt). Le JSON est fabriqué par json.dumps :
# un guillemet ou une barre oblique inverse dans le mot de passe ne casse pas la requête.
corps_correcteur="$(python3 -c 'import json, os; print(json.dumps({"password": os.environ["KIBANA_GRADER_PASSWORD"], "roles": ["wikipulse_lecteur"], "full_name": "Compte correcteur (lecture seule)"}))')"
curl -fsS -u "elastic:${ELASTIC_PASSWORD}" -X PUT -H 'Content-Type: application/json' \
  "${ES_URL}/_security/user/correcteur" --data-binary @- <<<"$corps_correcteur"
echo

curl -fsS -u "elastic:${ELASTIC_PASSWORD}" -X POST -H 'kbn-xsrf: true' \
  "${KIBANA_URL}/api/saved_objects/_import?overwrite=true" \
  -F "file=@${racine}/dashboard/kibana_export.ndjson"
echo
echo "Terminé : ${KIBANA_URL}/app/dashboards (tableau « WikiPulse : activité de Wikipédia »)."
