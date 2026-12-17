# Ingestion batch des Pageviews Wikimedia

Issue #11 — Responsable : @ashura-mane

## 1. Objectif

Télécharger les fichiers horaires Pageviews de Wikimedia et les déposer
sans transformation dans la zone bronze de HDFS.

## 2. Organisation des données

Les fichiers sont stockés dans :

`/datalake/bronze/pageviews/date=AAAA-MM-JJ/`

Conformément aux conventions du projet, une journée J contient :

- Les 23 fichiers horaires de J, de 01 h à 23 h.
- Le fichier de 00 h du lendemain.

Les 24 fichiers couvrent ainsi une journée complète en UTC.

## 3. Dépôt via WebHDFS

Le script utilise l'API HTTP WebHDFS avec la bibliothèque Python requests.

- NameNode : http://namenode:9870
- Utilisateur HDFS : wikipulse
- Création des dossiers avec MKDIRS.
- Dépôt des fichiers avec CREATE et overwrite=true.
- Vérification de la taille déposée avec GETFILESTATUS.

Les paramètres sont centralisés dans common/config.py et configurables
par les variables WEBHDFS_URL et HADOOP_USER_NAME.

## 4. Contrôle de l'intégrité

Wikimedia ne publie pas de fichier md5sums pour les Pageviews.

L'intégrité est contrôlée par :

- La taille annoncée par Content-Length, lorsqu'elle est disponible.
- La lecture intégrale du fichier gzip.
- La comparaison des tailles locale et HDFS.

Un téléchargement échoué est retenté jusqu'à trois fois.

## 5. Exécution

Les commandes Docker suivantes sont à exécuter depuis WSL ou la VM,
à la racine du dépôt, avec les services HDFS et Airflow démarrés
et le service hdfs-init terminé avec succès.

### Ingestion d'une journée

```bash
docker compose exec airflow-scheduler python -m ingestion.pageviews --date 2026-11-01
```

### Ingestion d'une période inclusive

```bash
docker compose exec airflow-scheduler python -m ingestion.pageviews --debut 2026-11-01 --fin 2026-11-14
```

Le script conserve le paramètre --date pour son utilisation par le DAG
quotidien de l'issue #25.

## 6. Idempotence

Une relance utilise les mêmes chemins et écrase les fichiers existants.

La partition n'est pas supprimée avant la réingestion afin de préserver les fichiers existants en cas d'échec de l'ingestion.

La validation réelle consiste à exécuter deux fois l'ingestion du
1er novembre 2026 et à comparer les résultats de la commande :

```bash
docker compose exec namenode hdfs dfs -ls /datalake/bronze/pageviews/date=2026-11-01
```

Les deux résultats doivent présenter les mêmes 24 fichiers et les mêmes tailles.

Si une partition contient des fichiers provenant de l'ancienne convention
horaire, elle doit être contrôlée avant validation.

## 7. Mesure du volume

À la fin de chaque journée, le script journalise :

- Le nombre de fichiers déposés.
- Le volume compressé en Go.
- Le nombre total de lignes.

Ces mesures alimentent l'issue #43 et le rapport du projet.

## 8. Intégration Airflow

Les répertoires common et ingestion sont montés en lecture seule
dans les conteneurs Airflow.

Le scheduler déclare une dépendance optionnelle envers hdfs-init
afin de préserver le démarrage indépendant du profil orchestration.

L'exécution de l'ingestion nécessite néanmoins un HDFS opérationnel.

Ce choix de dépendance optionnelle a été validé lors de la revue.

## 9. État de validation

- Tests unitaires : 16 tests réussis.
- Vérification Ruff : réussie.
- Compilation Python : réussie.
- Configuration Docker Compose : à valider après le dernier rebase.
- Exécution réelle sur HDFS : à valider sur la VM.
- Preuve d'idempotence : en attente.
- Mesure du volume réel : en attente.