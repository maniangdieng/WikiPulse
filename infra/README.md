# Infrastructure — conventions communes

Toute la plateforme tourne dans Docker Compose. Ce document fixe les règles que **chaque service**
respecte. Un relecteur refuse une PR qui ne les suit pas.

## 1. Organisation des fichiers

```
docker-compose.yml           point d'entrée : liste des include, ne contient aucun service
infra/<service>/compose.yml  un fichier par service, modifié uniquement par son responsable
infra/<service>/…            configuration du service (fichiers montés en lecture seule)
.env                         vraies valeurs (jamais dans Git) — copié depuis .env.example
```

Les chemins relatifs d'un `infra/<service>/compose.yml` (`env_file`, volumes `./…`) partent de
la **racine du dépôt** : `docker-compose.yml` inclut chaque fichier avec `project_directory: .`.
Écrire donc `./infra/<service>/conf`, et non `./conf`.

Pour **ajouter** un service : on complète son fichier `infra/<service>/compose.yml` (déjà
référencé dans `docker-compose.yml`). Pour un service qui n'existe pas encore dans la liste,
on crée le fichier **et** on ajoute une ligne `include` dans la même PR.

| Fichier | Profil | Issue | Responsable | Plafond |
|---|---|---|---|---|
| `infra/hadoop/` | `stockage` | #3 | @maniangdieng | 1,4 Go |
| `infra/iceberg-rest/` | `stockage` | #5 | @Yahyadrame | 0,4 Go |
| `infra/kafka/` | `flux` | #4 | @ashura-mane | 1,3 Go |
| `infra/producer/` | `flux` | #42, #13 | @ashura-mane | 0,15 Go |
| `infra/spark/` | `calcul` | #5 | @Yahyadrame | 3,0 Go |
| `infra/airflow/` | `orchestration` | #6 | @ashura-mane | 1,3 Go |
| `infra/elastic/` | `restitution` | #7 | @MameDiarra-D | 2,5 Go (ES 1,5 + Kibana 1) |
| `infra/api/` | `restitution` | #29 | @MameDiarra-D | 0,1 Go |
| `infra/caddy/` | `exposition` | #31 | @maniangdieng | 0,05 Go |
| **Total** | | | | **≈ 10,2 Go** (cible < 11 Go avec le système) |

## 2. Profils : ne démarrer que ce dont on a besoin

Un PC de développement ne peut pas faire tourner les 10 Go de la plateforme. Chaque service
appartient donc à un **profil** (sa couche) et au profil **`tout`** :

```bash
make up PROFILS=stockage              # HDFS + catalogue Iceberg
make up PROFILS=stockage,calcul       # + Spark  (travail sur les jobs batch)
make up PROFILS=flux                  # Kafka + producteur
make up PROFILS=tout                  # toute la plateforme (VM Oracle uniquement)
```

Un service qui dépend d'un autre déclare **aussi** le profil de sa dépendance si elle est
indispensable (ex. Kafdrop : `profiles: [flux, tout]`).

## 3. Modèle de service (à copier)

```yaml
services:
  mon-service:
    image: editeur/image:1.2.3          # version figée, JAMAIS « latest », existe en linux/arm64
    container_name: wikipulse-mon-service
    profiles: [macouche, tout]
    restart: unless-stopped             # obligatoire (exigence du sujet)
    mem_limit: 512m                     # obligatoire, voir le tableau du §1
    env_file: [.env]                    # ou environment: avec ${VARIABLE} venant de .env
    environment:
      TZ: UTC
    volumes:
      - mon-service-data:/data          # volume nommé pour les données persistantes
      - ./infra/mon-service/conf:/conf:ro
    ports:
      - "127.0.0.1:8080:8080"           # UNIQUEMENT lié à 127.0.0.1 : rien n'est exposé sur Internet
    healthcheck:                        # obligatoire : utilisé par depends_on et verify.sh
      test: ["CMD-SHELL", "curl -fsS http://localhost:8080/health || exit 1"]
      interval: 30s
      timeout: 5s
      retries: 5
      start_period: 60s
    logging:
      driver: json-file
      options: { max-size: "10m", max-file: "3" }   # évite de remplir le disque de la VM

volumes:
  mon-service-data:
```

## 4. Règles

1. **Noms de services = noms d'hôtes** sur le réseau interne : ils sont fixés dans
   [`docs/conventions.md`](../docs/conventions.md) et dans `common/config.py`. Ne pas les renommer.
2. **Un seul réseau** : le réseau par défaut du projet (`wikipulse_default`). Ne pas en déclarer d'autre.
3. **Aucun port public.** En local, les interfaces web sont liées à `127.0.0.1`. En production,
   seul Caddy publie 80 et 443 ; les autres services n'ont plus de section `ports`.
4. **arm64 obligatoire** : vérifier sur Docker Hub (onglet *Tags*, colonne *OS/ARCH*) que la
   version choisie existe en `linux/arm64`, sinon elle ne démarrera pas sur la VM Oracle.
   Si aucune image officielle n'existe en arm64 (cas de `apache/hadoop`), construire l'image dans
   `infra/<service>/Dockerfile` à partir d'une base multi-architecture, comme `infra/hadoop/`.
5. **Healthcheck** : la commande doit exister dans l'image (`curl` est absent de plusieurs images
   officielles). Vérifier avec `docker run --rm --entrypoint sh <image> -c 'command -v curl wget nc'`
   et adapter la commande (`wget -qO- …`, `nc -z localhost <port>`, outil propre au service).
6. **Secrets** : uniquement via `.env` ; ajouter chaque nouvelle variable dans `.env.example`
   avec une valeur factice, dans la même PR.
7. **Mesurer** : chaque PR qui ajoute un service indique la mémoire observée avec
   `docker stats --no-stream`.
8. **Tâche unique** (service éphémère comme `hdfs-init` ou `elasticsearch-setup`) : `restart: "no"`,
   pas de healthcheck ; les services qui en dépendent utilisent
   `depends_on: { <tâche>: { condition: service_completed_successfully } }`.

## 5. Docker sur un PC Windows (WSL)

Docker tourne dans WSL 2. Toutes les commandes `make` et `docker` se lancent **dans WSL**,
depuis le dossier du dépôt (`cd /mnt/c/Users/<vous>/…/WikiPulse`).

- Première fois : `sudo apt update && sudo apt install -y make` (outil `make` absent par défaut).

- Mémoire allouée à WSL : fichier `%UserProfile%\.wslconfig`, section `[wsl2]`, clé `memory=`.
  Laissez au moins 2 à 3 Go à Windows. Après modification : `wsl --shutdown`.
- Elasticsearch exige `vm.max_map_count ≥ 262144` :
  `sudo sysctl -w vm.max_map_count=262144` (à refaire après chaque redémarrage de WSL).
  Sur la VM Oracle (Linux), le rendre permanent :
  `echo 'vm.max_map_count=262144' | sudo tee /etc/sysctl.d/99-elasticsearch.conf && sudo sysctl --system`
- Les fins de ligne sont forcées en LF par `.gitattributes` : ne pas désactiver ce réglage.

## 6. Orchestration Airflow (#25)

### Interface web

- Airflow : `http://127.0.0.1:8085` depuis la machine hôte.
- Port interne du conteneur : 8080.
- Le port externe 8085 évite le conflit avec l'interface Spark Master (8080).
- Le healthcheck conserve le port interne 8080.

### Exécution des jobs Spark

Airflow utilise LocalExecutor et pilote le conteneur existant
`wikipulse-spark-worker` via le SDK Docker et le socket `/var/run/docker.sock`.

Cette architecture évite d'installer une seconde instance de Spark dans Airflow
et respecte le principe de mutualisation des ressources de la VM.

### Configuration du groupe Docker

La variable `DOCKER_GID` est définie à 0 par défaut dans
`.env.example` pour Docker Desktop.

Sur la VM Linux, récupérer le GID réel du socket Docker :

```bash
stat -c '%g' /var/run/docker.sock
```

Renseigner cette valeur dans la variable `DOCKER_GID` du fichier `.env`.

Les membres disposant déjà d'un fichier `.env` doivent également
y ajouter cette variable, sans écraser leurs paramètres existants.

Les workflows GitHub Actions utilisent la valeur par défaut
définie dans `.env.example`.

### Vérification sur la VM

Après le démarrage des services, vérifier l'accès au SDK Docker :

```bash
docker compose exec airflow-scheduler python -c "import docker; print(docker.from_env().ping())"
```

Résultat attendu : `True`.

Si le module `docker` est absent, ajouter dans l'environnement Airflow
`_PIP_ADDITIONAL_REQUIREMENTS: "docker==7.1.0"` puis recréer les services concernés.

### Sécurité

Le montage du socket Docker donne aux conteneurs Airflow un contrôle étendu
sur Docker et potentiellement sur la machine hôte.

Ce choix est réservé à la VM dédiée au projet, dans un environnement fermé
et administré par des utilisateurs de confiance. L'accès à Airflow et la
modification des DAG doivent être strictement contrôlés.

Ce choix d'architecture et ses implications doivent être documentés dans le rapport.

### Travail restant

- Adapter la tâche d'ingestion Pageviews après résolution de #11.
- Ajouter le chargement Elasticsearch après résolution de #28.
- Intégrer les contrôles qualité de #26.
- Valider le SDK Docker, les permissions du socket et l'exécution des jobs sur la VM.
- Exécuter le backfill du 1er au 21 novembre 2026 et capturer le graphe du DAG.
