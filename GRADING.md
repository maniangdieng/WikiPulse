# GRADING – Groupe 3 – Thème T3

> Fiche pour le correcteur, à jour au 1er janvier 2027. Plateforme évaluée : le serveur partagé DataPulse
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

- **Batch** : `g3_batch_quotidien` a tourné sur le serveur pour la journée du 4 novembre 2026 (1 h 40), la seule
  chargée. Six tâches sur sept ont réussi : ingestion, bronze, silver, gold, contrôles qualité et chargement
  Elasticsearch. Le run reste marqué « échoué » à cause de la septième, `comparaison_mapreduce` : elle est corrigée
  (#118), mais n'a pas été relancée. Les autres tâches n'en dépendent pas.
- **Flux** : le producteur alimentait `g3.events` lors de la vérification du 1er janvier 2027 à 12 h 21 UTC.
- **Streaming** : le job Spark est arrêté sur le serveur. L'enseignante l'a stoppé à cause d'un défaut de Spark 4.1.1,
  corrigé depuis ; il n'a pas été relancé. Les indicateurs 1 à 6 n'y sont donc plus alimentés : Elasticsearch garde
  les données du 29 décembre. Ils ont été démontrés de bout en bout en local le 25 décembre.

## Dernière sortie de verify.sh (horodatée)

Exécution du **1er janvier 2027 à 12 h 21 UTC**, sur le serveur, avec le compte `g3e1`, en 3 secondes. Le tableau
résume les résultats ; ce n'est pas la sortie brute du script.

| Contrôle | Résultat | Détail |
|---|---|---|
| HDFS `/datalake/g3/bronze` | OK | 24 fichiers, 999,9 Mo |
| HDFS `/warehouse/g3_silver` | OK | 141 fichiers, 698,4 Mo |
| HDFS `/warehouse/g3_gold` | OK | 227 fichiers, 762,4 Mo |
| Kafka, topic `g3.events` | OK | 3 partitions, 668 217 messages, dernier message il y a 0 min |
| Iceberg `g3_bronze.pageviews` | OK | 118 606 440 lignes |
| Iceberg `g3_silver.pageviews` | OK | 67 317 250 lignes |
| Iceberg `g3_silver.recentchange` | OK | 460 126 lignes |
| Iceberg `g3_gold.fait_consultation` | OK | 67 317 250 lignes |
| Iceberg, autres tables gold remplies | OK | `dim_acces` 2, `dim_page` 11 796 347, `dim_temps` 24, `dim_wiki` 7, `indicateurs_temps_reel` 1 349, `top_pages_jour` 700 |
| Iceberg `g3_bronze.recentchange` | avertissement | vide : le flux brut n'est pas archivé sur le serveur, par choix (#96) |
| Iceberg, deux tables de quarantaine | 2 avertissements | vides : aucun rejet |
| Iceberg `ref_modifs_horaires`, `ref_vues_horaires`, `ref_vues_pages` | 3 KO | vides |
| Airflow `g3_creer_tables` | OK | dernier run réussi |
| Airflow `g3_batch_quotidien` | KO | dernier run échoué, à cause de `comparaison_mapreduce` |
| Airflow `g3_fraicheur_streaming`, `g3_hello_wikipulse` | 2 KO | jamais lancés |
| Elasticsearch `g3-batch-2026.11.04` | OK | 226 documents |
| Elasticsearch `g3-temps-reel-2026.12.29` | OK | 55 976 documents |
| Fraîcheur de `g3-temps-reel` | KO | dernière fenêtre terminée il y a 3 621 min : streaming arrêté |
| Elasticsearch `g3-croise` | avertissement | aucun document |
| **Bilan** | | **7 échecs, 4 avertissements** |

Les sept échecs décrivent l'état réel de la plateforme : références historiques non calculées, tâche MapReduce non
relancée, deux DAG jamais lancés et streaming arrêté. Les cinq briques (HDFS, Kafka, Iceberg, Airflow,
Elasticsearch) répondent toutes au script.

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

   -> 67 317 250 lignes, comme dans la sortie de `verify.sh` ci-dessus et dans la mesure locale sur les mêmes
   24 fichiers ([`mesures-batch.md`](docs/rapport/mesures-batch.md)).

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

   -> `"count":226` (indicateurs 7 à 9 du 4 novembre). La fraîcheur de moins de 5 minutes ne se vérifie que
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
