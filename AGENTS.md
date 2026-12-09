# Consignes pour les assistants de code (IA)

Ce fichier s'adresse à tout assistant d'IA utilisé sur ce dépôt (complétion de code, chat ou agent).
Les membres de l'équipe le font lire à leur assistant en début de session. Il complète
[`CONTRIBUTING.md`](CONTRIBUTING.md), qui reste la règle pour les humains.

## Contexte du projet

- **WikiPulse** : projet DataPulse du module Big Data (Master 2 Génie Logiciel, UASZ), groupe 3,
  thème T3 « Activité de Wikipédia ».
- Architecture **Lambda simplifiée** sur un **lakehouse** :
  - batch : fichiers horaires Wikimedia Pageviews (1er–21 novembre 2026, ~20 Go) → ingestion Python
    lancée par Airflow → HDFS `/datalake/bronze/pageviews/date=AAAA-MM-JJ/` → Iceberg bronze ;
  - flux : EventStreams `recentchange` (SSE) → producteur Kafka Python → topic `wiki.recentchange`
    (3 partitions, clé = nom du wiki, KRaft, 1 broker, rétention 24 h) → Spark Structured Streaming
    (fenêtres, watermark 10 min, checkpoint) ;
  - lakehouse : HDFS + Apache Iceberg (catalogue REST), zones bronze / silver / gold ;
    gold = schéma en étoile `fait_consultation`, `dim_temps`, `dim_wiki`, `dim_page`, `dim_acces`,
    plus `gold.indicateurs_temps_reel` ;
  - restitution : Elasticsearch 8 (tas 1 Go, un index par jour) ; visualisation : Kibana
    (rafraîchi toutes les 30 s) ; bonus : API FastAPI avec `/health`, CI GitHub Actions ;
  - tout tourne dans Docker Compose derrière Caddy (HTTPS, Let's Encrypt) sur Oracle Cloud
    Always Free (Ampere A1, **arm64**, 2 OCPU, 12 Go).
- Wikipédias suivies en silver : `fr`, `en`, `es`, `de`, `ar`, `pt`, `wo`.
- Référence : `docs/fiche-cadrage-G3-T3-v2.pdf` (version corrigée après le retour de l'enseignante,
  résumé dans `docs/retour-cadrage.md`). La v1 est conservée pour l'historique.

## Arborescence imposée par le sujet (ne pas la modifier)

```
README.md  GRADING.md  docker-compose.yml  .env.example  verify.sh
infra/            configurations : hadoop, kafka, spark, airflow, proxy
ingestion/        producteur Kafka, scripts d'ingestion batch
spark/batch/      bronze→silver, silver→gold
spark/streaming/  job Structured Streaming
mapreduce/        job comparatif + mesures
sql/              DDL Iceberg et requêtes analytiques commentées
airflow/dags/     DAG(s)
serving/          modèle de données Elasticsearch, scripts de chargement
dashboard/        export du tableau de bord (ndjson Kibana…)
api/              API FastAPI (bonus)
tests/            tests unitaires PySpark et contrôles qualité
.github/workflows/ci.yml
```

## Règles absolues

1. **Ne jamais te déclarer auteur, co-auteur ou contributeur.** N'ajoute **aucun** trailer
   `Co-Authored-By`, aucune mention « Generated with », « Made with », « Written by » ou équivalente,
   aucune signature, aucun nom d'assistant ou d'éditeur d'IA, dans les commits, messages de PR,
   issues, commentaires de code ou fichiers. Les commits sont faits sous l'identité Git du membre.
2. **Ne jamais pousser sur `main`**, ne jamais faire de `push --force` sur une branche partagée,
   ne jamais fusionner une PR. Travaille sur une branche `<type>/<n°issue>-<description>`.
3. **Aucun secret** dans un fichier suivi par Git : mots de passe, jetons, sel de pseudonymisation
   vont dans `.env` (ignoré) ; ajoute le nom de la variable avec une valeur factice dans
   `.env.example`.
4. **Aucun fichier de données** dans Git (`.gz`, `.parquet`, gros `.json`, checkpoints, logs).
5. **Données personnelles** : le champ `user` d'EventStreams est pseudonymisé en HMAC-SHA256 avec la clé
   `PSEUDO_SALT` **dès le producteur**, avant l'envoi dans Kafka (module partagé
   `common/pseudonymize.py`). Le flux brut n'existe que dans l'archive bronze écrite par le
   producteur ou le collecteur (accès restreint, rétention 30 jours). N'écris jamais de code qui expose un pseudonyme ou une IP
   au-delà de la zone bronze, ni dans les logs, ni dans Elasticsearch, ni dans le tableau de bord.
6. **Reste dans le périmètre de l'issue** en cours. Ne modifie pas le code d'un autre module sans
   le signaler explicitement au membre qui t'utilise.

## Contraintes techniques

- **Profil léger** : chaque service Docker a un `mem_limit` ; budget total < 11 Go
  (plafonds `mem_limit` : HDFS 1,4 Go, Kafka + Kafdrop 1,3 Go, Spark 3 Go — exécuteur streaming 1 Go +
  batch 2 Go —, Airflow + PostgreSQL 1,3 Go, catalogue REST 0,4 Go, Elasticsearch 1,5 Go (tas 1 Go),
  Kibana 1 Go, Caddy + producteur + API 0,3 Go ; total 10,2 Go, à vérifier avec `docker stats`).
- **arm64** : n'utilise que des images disponibles en `linux/arm64`. Pas de tag `latest`.
- `restart: unless-stopped` sur chaque service ; aucun port d'administration exposé sur Internet,
  seul Caddy publie 80/443.
- Python : versions figées dans `requirements.txt` ; code testable (fonctions de transformation
  PySpark pures, testées avec `pytest` sur une SparkSession locale).
- Ingestion **idempotente** : relancer une date réécrit sa partition, sans doublon.
- Airflow : `retries`, alertes en cas d'échec, paramétrage par date d'exécution (`{{ ds }}`).
- Vérifie la documentation officielle de la version utilisée avant de proposer une option de
  configuration ; signale clairement toute incertitude au lieu d'inventer.

## Style

- Commentaires, docstrings, documentation et messages de commit **en français**.
- Messages de commit au format Conventional Commits :
  `feat(ingestion): télécharger les pageviews d'une date` puis `Refs #<n°>`.
- Code simple et lisible : le membre doit pouvoir expliquer chaque ligne à l'enseignante.
  Préfère une solution claire à une solution astucieuse, et explique tes choix au membre.
- Tout code repris d'une source extérieure est cité en commentaire (URL et licence).

## Avant de rendre la main

- Les tests passent (`pytest tests/`), le service démarre (`docker compose up -d <service>`).
- Le `README.md` et `.env.example` sont à jour si tu as ajouté une variable ou une commande.
- Rappelle au membre de **noter cet usage de l'IA** pour l'annexe E du rapport
  (outil, partie concernée, vérifications faites).
