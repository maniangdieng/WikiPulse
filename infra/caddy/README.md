# Caddy — point d'entrée HTTPS unique (issue #31)

Caddy est le **seul** service qui publie des ports : 80 (défi Let's Encrypt et redirection vers
HTTPS) et 443. Tous les autres services sont liés à `127.0.0.1` en local et injoignables de
l'extérieur.

## 1. Routes

| URL | Service | Authentification | Préfixe |
|---|---|---|---|
| `/` | redirection vers `/dashboard/` | – | – |
| `/dashboard/` | `kibana:5601` | comptes Elasticsearch (correcteur : rôle `viewer`) | retiré par Caddy |
| `/airflow/` | `airflow-webserver:8080` | comptes Airflow (correcteur : rôle `Viewer`) | conservé |
| `/kafka/` | `kafdrop:9000` | HTTP Basic par Caddy + **GET/HEAD seulement** | conservé |
| `/spark/` | `spark-master:8080` | HTTP Basic par Caddy + **GET/HEAD seulement** | retiré par Caddy |
| `/api/` | `api:8000` | aucune (lecture seule, aucune donnée personnelle) | retiré par Caddy |
| autre chemin | – | – | 404 |

Kafdrop et l'interface Spark n'ont pas de gestion de comptes : Caddy demande le compte
correcteur et répond **403** à toute méthode autre que GET/HEAD (création ou suppression de
topic, arrêt d'une application Spark). Le compte correcteur ne peut donc rien y modifier.

## 2. Réglages attendus des autres services

Chaque interface doit savoir sous quel préfixe elle est servie, sinon ses liens et ses
redirections pointent vers `/`. Ces réglages vivent dans les fichiers de leurs responsables :

| Service (responsable) | Réglage |
|---|---|
| Kibana (@MameDiarra-D, `infra/elastic/compose.yml`) | `SERVER_BASEPATH: /dashboard`, `SERVER_REWRITEBASEPATH: "false"`, `SERVER_PUBLICBASEURL: https://${DOMAIN}/dashboard` ; utilisateur correcteur avec le rôle intégré `viewer` (#28) |
| Airflow (@ashura-mane, `infra/airflow/compose.yml`) | `AIRFLOW__WEBSERVER__BASE_URL: https://${DOMAIN}/airflow`, `AIRFLOW__WEBSERVER__ENABLE_PROXY_FIX: "True"`, healthcheck sur `http://localhost:8080/airflow/health` ; dans `airflow-init`, utilisateur `correcteur` avec `--role Viewer` et `AIRFLOW_GRADER_PASSWORD` |
| Kafdrop (@ashura-mane, `infra/kafka/compose.yml`) | `SERVER_SERVLET_CONTEXTPATH: /kafka` |
| Spark (@Yahyadrame, `infra/spark/`) | `spark.ui.reverseProxy true` et `spark.ui.reverseProxyUrl /spark` sur le master, le worker et les applications (`spark-defaults.conf`) |
| API (@MameDiarra-D) | `API_ROOT_PATH=/api` dans le `.env` de production |

Avec `SERVER_REWRITEBASEPATH: "false"`, l'API de Kibana reste joignable **sans** préfixe sur
`kibana:5601` et `localhost:5601` : les scripts d'import du tableau de bord ne changent pas.
Les pages web de Kibana, elles, s'ouvrent alors par Caddy (`https://localhost/dashboard/` en
local).

## 3. Mise en route

Dans `.env` :

```bash
DOMAIN=localhost                 # en local ; le vrai domaine sur la VM
ACME_EMAIL=adresse@exemple.org   # avis d'expiration Let's Encrypt
CADDY_GRADER_USER=correcteur
# Hachage bcrypt du mot de passe, ENTRE APOSTROPHES (il contient des « $ ») :
#   docker run --rm caddy:2.11.9-alpine caddy hash-password --plaintext 'le-mot-de-passe'
CADDY_GRADER_PASSWORD_HASH='$2a$14$…'
```

```bash
make up PROFILS=exposition,flux      # Caddy + Kafka/Kafdrop, par exemple
```

- En local, Caddy signe le certificat de `localhost` avec sa propre autorité : le navigateur
  affiche un avertissement, c'est normal (`curl -k` pour les essais).
- Sur la VM, le DNS du domaine doit pointer vers l'IP publique **avant** le premier démarrage,
  et les ports 80 et 443 doivent être ouverts : Caddy obtient alors le certificat seul et le
  renouvelle. Les certificats sont dans le volume `caddy-data` : ne pas le supprimer
  (Let's Encrypt limite le nombre de certificats par semaine).
- Le mot de passe en clair du correcteur ne figure que dans l'annexe confidentielle (A), jamais
  dans Git.

## 4. Vérifications (critères de #31)

```bash
# Depuis une autre machine (hors de la VM) : seuls 80 et 443 doivent être ouverts
nmap -Pn -p- --open <IP-publique>

# Compte correcteur en lecture seule
curl -s -o /dev/null -w '%{http_code}\n' https://<domaine>/kafka/                        # 401
curl -s -o /dev/null -w '%{http_code}\n' -u correcteur:… https://<domaine>/kafka/        # 200
curl -s -o /dev/null -w '%{http_code}\n' -u correcteur:… -X POST https://<domaine>/kafka/topic/wiki.recentchange/delete  # 403
```

Sur Kibana et Airflow, la lecture seule vient des rôles (`viewer`, `Viewer`) : se connecter
avec le compte correcteur et vérifier qu'aucun bouton de modification n'est actif (pas de
pause/déclenchement de DAG, pas d'édition du tableau de bord).

Essai réalisé (21/12/2026, Caddy 2.11.9, services remplacés par des serveurs écho) : routage et
préfixes conformes au tableau du §1, 401 sans compte ou avec un mauvais mot de passe, 403 sur
POST vers `/kafka` et `/spark`, 404 sur un chemin inconnu, redirection HTTP → HTTPS (308),
healthcheck `healthy`, **16 Mo** de mémoire.
