# DAG Airflow du serveur DataPulse (#97)

Les DAG ciblent Airflow 3.4 et le dépôt `/opt/datapulse/groupes/g3`.
Le serveur fournit le cluster, le catalogue Iceberg et la connexion Spark
par défaut ; les DAG ne les redéfinissent pas et n'utilisent pas le socket Docker.
Le Compose local historique d'Airflow 2.10 n'est pas migré dans cette issue :
la validation d'exécution de ces DAG se fait sur DataPulse.

## DAG et tâches

- `g3_batch_quotidien` : ingestion Pageviews → bronze → silver → gold →
  contrôles qualité → Elasticsearch. MapReduce lit les mêmes fichiers horaires
  après l'ingestion et écrit dans `/datalake/g3/mapreduce/date=AAAA-MM-JJ`.
- `g3_fraicheur_streaming` : contrôle toutes les deux minutes, sans retry,
  seuil de cinq minutes dans `common/fraicheur_streaming.py`.
- `g3_creer_tables` : crée les tables Iceberg `lake.g3_bronze`, `lake.g3_silver` et `lake.g3_gold`
  avec les scripts de `sql/` (#32). Manuel, **à lancer une fois avant le premier batch et avant de
  compter sur le streaming**, qui écrivent dans des tables existantes. Relançable sans perte
  (`CREATE … IF NOT EXISTS`).
- `g3_hello_wikipulse` : démonstration manuelle.
- Chaque job Spark et MapReduce prend une place du pool partagé `spark`.
  Spark demande un exécuteur avec un cœur et 1 Go, driver de 512 Mo.

Le batch conserve les dates du 1er au 14 novembre 2026 et une seule exécution
active. Le calendrier explicite à 03 h UTC préserve la date logique `{{ ds }}`
du jour traité, même avec les nouveaux réglages d'Airflow 3. Une activation
avec catchup crée les runs historiques en attente : convenir avec le responsable
de l'intégration et l'enseignante du lancement dans le créneau autorisé.

## Paramètres et confidentialité

`GROUPE=g3` sélectionne les chemins et noms du serveur. Le mot de passe
Elasticsearch est passé par la variable Airflow `g3_es_password`, sans
affichage explicite dans les journaux ni copie dans Git. Le master et le
catalogue restent gérés par le serveur.

La chaîne Pageviews n'a pas besoin de `HASH_SALT` ou de `KAFKA_TOPIC` :
le serveur n'autorise pas d'archive brute recentchange avec le champ user
en clair (#96) et le streaming alimente déjà Silver recentchange. On ne
programme donc pas `silver_recentchange.py` sur cette archive absente, ni
une réécriture concurrente de Silver. Si un traitement historique autorisé
est demandé, le sel proviendra de `g3_hash_salt` et son masquage devra être
confirmé sur le serveur avant utilisation (voir #105).

## Vérifications

- `python -m pytest tests/test_wikipulse_daily.py -q` (tests des contrats des DAG).
- Tests de #105 : `python -m pytest tests/test_dags_reglages_groupe.py -q`.
- Sur DataPulse : `airflow dags list-import-errors`, puis vérifier les trois
  identifiants, le pool partagé, le binaire Spark et la configuration fournie
  pour la connexion Spark par défaut et `HADOOP_STREAMING_JAR`.
- Exécuter un run complet du batch pendant le créneau autorisé ; conserver
  une capture des tâches et des dates sans afficher les réglages secrets.
- Vérifier la fraîcheur du streaming et la sortie MapReduce de la date.
