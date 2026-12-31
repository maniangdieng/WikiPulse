# GRADING – Groupe 3 – Thème T3

> Fiche pour le correcteur, à jour au 31 décembre 2026. Plateforme évaluée : le serveur partagé DataPulse
> (`https://10.158.31.80/`), accessible depuis le réseau de l'UASZ.

## Accès (identifiants : annexe confidentielle du rapport)

Aucun mot de passe ne figure dans ce dépôt.

| Interface | URL | Compte | Rubriques |
|---|---|---|---|
| Tableau de bord (Kibana, espace `g3`) | https://10.158.31.80/kibana/s/g3/app/dashboards | compte de lecture `g3_lecture` | R7, R9 |
| Airflow (DAG `g3_*`) | depuis l'accueil https://10.158.31.80/ | compte Airflow du groupe | R2, R8 |
| Kafka UI (Kafdrop, topic `g3.events`) | https://10.158.31.80/kafka/ | compte de la plateforme | R3 |
| Requêtes SQL (JupyterHub) | depuis l'accueil https://10.158.31.80/ | comptes `g3e1` à `g3e4` | R4, R5 |
| Journaux des conteneurs | https://10.158.31.80/logs/ | compte de la plateforme | R6, R10 |
| API (bonus) | https://10.158.31.80/g3/api/health | – | Bonus |

Le navigateur peut demander d'accepter le certificat : la plateforme utilise son propre certificat racine.

## État au moment du rendu

- **Batch** : `g3_batch_quotidien` a réussi sur le serveur pour la journée du 4 novembre 2026 (environ 1 h 39).
  C'est la seule journée chargée sur le serveur.
- **Flux** : le producteur alimentait `g3.events` lors de la vérification du 31 décembre à 18 h 01 UTC.
- **Streaming** : le job Spark est arrêté sur le serveur. L'enseignante l'a stoppé à cause d'un défaut de Spark 4.1.1,
  corrigé depuis ; il n'a pas été relancé. Les indicateurs 1 à 6 n'y sont donc pas alimentés. Ils ont été démontrés
  de bout en bout en local le 25 décembre (captures au chapitre 8 du rapport).

## Dernière sortie de verify.sh (horodatée)

Exécution du **31 décembre 2026 à 18 h 01 UTC**, sur le serveur, avec le compte `g3e1`. Le tableau résume les
résultats ; ce n'est pas la sortie brute du script.

| Contrôle | Résultat | Détail |
|---|---|---|
| Kafka, topic `g3.events` | OK | 3 partitions, 329 423 messages, dernier message il y a 0 min |
| HDFS `/datalake/g3/bronze` | OK | 24 fichiers, environ 1 Go |
| HDFS `/datalake/g3/silver` | KO | zone vide : les données silver sont dans les tables Iceberg |
| HDFS `/datalake/g3/gold` | KO | zone vide : même raison |
| Catalogue Iceberg `iceberg-rest:8181` | KO | nom non résolu depuis le conteneur de vérification |
| Airflow `airflow-apiserver:8080` | KO | HTTP 405 |
| Elasticsearch `elasticsearch:9200` | KO | HTTP 403 |
| **Bilan** | | **5 échecs, 0 avertissement** |

Ces échecs viennent de l'emplacement des données, des droits du compte et du réseau du conteneur de vérification.
Ils laissent Iceberg, Airflow et Elasticsearch non vérifiés par le script : les requêtes ci-dessous les contrôlent
autrement.

Pour relancer, dans un terminal JupyterLab, à la racine du dépôt :

```bash
GROUPE=g3 ./verify.sh
```

`ES_PASSWORD` et `AIRFLOW_PASSWORD` doivent être définis dans le terminal ou dans un fichier `.env` non suivi.

## Requêtes de vérification (résultat attendu)

Requêtes 1 à 4 : Spark SQL, dans une session où le catalogue `lake` est configuré. Le notebook
[`sql/requetes_sql.ipynb`](sql/requetes_sql.ipynb) en contient d'autres, prêtes pour JupyterHub. En local, remplacer
`lake.g3_gold` par `lake.gold`.

1. Tables de la zone gold :

   ```sql
   SHOW TABLES IN lake.g3_gold;
   ```

   -> schéma en étoile : `fait_consultation`, `dim_temps`, `dim_wiki`, `dim_page`, `dim_acces` ; et aussi
   `top_pages_jour`, `indicateurs_temps_reel`, `ref_modifs_horaires`, `ref_vues_pages`, `ref_vues_horaires`.

2. Volume du 4 novembre 2026 :

   ```sql
   SELECT COUNT(*) FROM lake.g3_gold.fait_consultation WHERE to_date(ts) = DATE '2026-11-04';
   ```

   -> 67 317 250 lignes (valeur mesurée en local sur les mêmes 24 fichiers,
   [`mesures-batch.md`](docs/rapport/mesures-batch.md)).

3. Instantanés Iceberg :

   ```sql
   SELECT committed_at, snapshot_id, operation FROM lake.g3_gold.fait_consultation.snapshots ORDER BY committed_at;
   ```

   -> un instantané par écriture du job gold. Une seule journée étant chargée sur le serveur, il peut n'y en avoir
   qu'un ; la démonstration locale en montre 6.

4. Time travel, avec un `snapshot_id` de la requête 3 :

   ```sql
   SELECT COUNT(*) FROM lake.g3_gold.fait_consultation VERSION AS OF <snapshot_id>;
   ```

   -> nombre de lignes à cet instantané. Démonstration locale : 3 lignes au premier instantané, 74 310 607 lors de
   la démonstration ([`iceberg-demo.md`](docs/rapport/iceberg-demo.md), script `sql/iceberg_demo.sql`).

5. Elasticsearch, depuis un terminal JupyterLab :

   ```bash
   curl -s -u "g3:$ES_PASSWORD" "http://elasticsearch:9200/g3-batch-2026.11.04/_count"
   ```

   -> `"count":56202` (indicateurs 7 à 9 du 4 novembre). La fraîcheur de moins de 5 minutes ne se vérifie que
   si le streaming tourne : `./verify.sh` l'affiche alors pour `g3-temps-reel`.

6. API :

   ```bash
   curl -sk https://10.158.31.80/g3/api/health
   ```

   -> `{"statut":"ok","elasticsearch":"disponible"}`.

## Où trouver chaque exigence

| Exigence | Fichier(s) |
|---|---|
| Étape 1 – Ingestion batch (R2) | `ingestion/pageviews.py`, `airflow/dags/wikipulse_daily.py`, `docs/ingestion-pageviews.md` |
| Étape 2 – Ingestion temps réel (R3) | `ingestion/producer.py`, `common/pseudonymize.py`, `docs/producteur-datapulse.md` |
| Étape 3 – Lakehouse et modélisation (R4) | `sql/bronze.sql`, `sql/silver.sql`, `sql/gold.sql`, `sql/gold_indicateurs.sql`, `docs/schema-etoile.md` |
| Étape 3.3 – Time travel, évolution de schéma (R4) | `sql/iceberg_demo.sql`, `docs/rapport/iceberg-demo.md` |
| Étape 4 – Traitements batch (R5) | `spark/batch/load_bronze_pageviews.py`, `spark/batch/silver_pageviews.py`, `spark/batch/silver_to_gold.py` |
| Étape 4.3 – Requêtes analytiques (R5) | `sql/analytique.sql`, `sql/requetes_sql.ipynb` |
| Étape 4.4 – MapReduce et Spark (R5) | `mapreduce/mapper.py`, `mapreduce/reducer.py`, `mapreduce/vues_spark.py`, `mapreduce/RESULTATS.md` |
| Étape 5 – Traitements temps réel (R6) | `spark/streaming/main.py`, `spark/streaming/streaming_job.py`, `spark/streaming/flux_silver.py` |
| Étape 5.3 – Flux croisé avec l'historique (R6) | `spark/streaming/croises.py`, `spark/batch/references_historiques.py`, `docs/rapport/indicateurs-croises.md` |
| Étape 6 – Restitution NoSQL (R7) | `serving/templates/`, `serving/load_gold.py`, `docs/rapport/modele-elasticsearch.md` |
| Étape 7 – Orchestration (R8) | `airflow/dags/wikipulse_daily.py`, `airflow/dags/wikipulse_creer_tables.py`, `docs/airflow-datapulse.md` |
| Étape 7.3 – Fraîcheur du streaming (R8) | `airflow/dags/wikipulse_streaming_health.py`, `common/fraicheur_streaming.py` |
| Étape 8 – Visualisation (R9) | `dashboard/kibana_export.ndjson`, `dashboard/importer.sh`, `dashboard/README.md` |
| Déploiement et sécurité (R10) | `docker-compose.yml`, `infra/`, `.env.example`, `docs/donnees-personnelles.md`, `docs/conventions.md` |
| Étape 9.1 – Vérification (R11) | `verify.sh`, `infra/verifier_compose.sh` |
| Étape 9.2 – Contrôles qualité et tests (R11) | `spark/batch/controles_qualite.py`, `tests/`, `.github/workflows/ci.yml` |
| Rapport et vidéo (R12) | rapport PDF remis séparément ; [dossier de la vidéo](https://drive.google.com/drive/folders/1FUuAgqWr-4pJefrv-a_rZrculYA3Bsa0) |
| Organisation du groupe (R13) | `CONTRIBUTING.md`, `docs/methodologie.md`, issues et pull requests GitHub |
| Bonus – API | `api/main.py`, `api/README.md` |
