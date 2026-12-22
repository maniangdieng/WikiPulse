# spark/ — traitements PySpark

- `batch/` : jobs bronze → silver → gold (#12, #15, #16, #17), lancés par Airflow avec `--date AAAA-MM-JJ` — @Yahyadrame
- `streaming/` : jobs Structured Streaming (#14, #22, #23) — @MameDiarra-D

Règles :

1. Session : `from common.spark import creer_spark` (catalogue Iceberg déjà configuré).
2. Noms de tables : `charger_config().table("silver", "pageviews")`, jamais en dur.
3. Séparer **lecture / transformation / écriture** : les transformations sont des fonctions
   `DataFrame -> DataFrame` testées dans `tests/` avec la fixture `spark`.
4. Idempotence : réécrire la partition de la date traitée (`overwritePartitions()`), jamais d'ajout aveugle.
5. Rejets dans `quarantine.*` avec une colonne `motif_rejet`.

## Bronze (#12)

Tables : `sql/bronze.sql` (à lancer une fois). Puis, depuis `spark-worker` :

```bash
/opt/spark/bin/spark-sql -f /opt/wikipulse/sql/bronze.sql
/opt/spark/bin/spark-submit /opt/wikipulse/spark/batch/load_bronze_pageviews.py --date 2026-11-01
/opt/spark/bin/spark-submit /opt/wikipulse/spark/batch/load_bronze_recentchange.py --date 2026-12-13
```

`lake.bronze.recentchange` contient des pseudonymes et des IP en clair. Rétention : 30 jours
(purge et expiration des snapshots à chaque chargement). La purge se compte depuis aujourd'hui, pas
depuis `--date` : recharger un jour de plus de 30 jours l'insère puis le supprime aussitôt. Accès : aucun port HDFS ni catalogue
exposé sur Internet ; dans le réseau Docker, seuls nos jobs (utilisateur `wikipulse`) la lisent.

## Silver pageviews (#15)

Après le chargement bronze de la date, depuis `spark-worker` :

```bash
/opt/spark/bin/spark-sql -f /opt/wikipulse/sql/silver.sql   # une fois
/opt/spark/bin/spark-submit /opt/wikipulse/spark/batch/silver_pageviews.py --date 2026-11-01
```

Le job échoue si `bronze ≠ silver + quarantaine + filtrées`. `acces` vaut `desktop` ou `mobile-web` :
les fichiers Pageviews n'isolent pas les applications mobiles.

## Silver recentchange (#16)

Après le chargement bronze de J (et de J+1 pour les événements en retard), depuis `spark-worker` :

```bash
/opt/spark/bin/spark-submit /opt/wikipulse/spark/batch/silver_recentchange.py --date 2026-12-13
```

Les tables sont dans `sql/silver.sql`. `PSEUDO_SALT` doit être renseigné dans `.env`. À planifier
après le bronze de J+1 ; le job peut être relancé sans doublon.

## Flux → silver (#14)

Job continu : Kafka (`wiki.recentchange`, événements déjà pseudonymisés par le producteur) →
`lake.silver.recentchange`. C'est l'archive du flux qui sert d'historique à l'indicateur 4 (#23).
Tables : `sql/silver.sql` (déjà créées pour #16). Le job se lance depuis `spark-worker`, en arrière-plan :

```bash
docker exec -d -e KAFKA_BOOTSTRAP=kafka:29092 wikipulse-spark-worker sh -c \
  "/opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4 \
   --conf spark.jars.ivy=/tmp/.ivy2 /opt/wikipulse/spark/streaming/flux_silver.py > /tmp/flux_silver.log 2>&1"
docker exec wikipulse-spark-worker grep -E "lot [0-9]+|ERROR" /tmp/flux_silver.log   # après 4-6 min
```

Deux contournements en attendant un correctif de l'image Spark (issue #5) :
`KAFKA_BOOTSTRAP=kafka:29092` (sans lui, Spark est renvoyé vers `localhost:9092`, injoignable depuis
le conteneur) et `--packages` (le connecteur `spark-sql-kafka` n'est pas dans l'image ; il est
téléchargé au premier lancement). Le premier micro-lot apparaît 4 à 6 min après le lancement.

- Mêmes règles que #16 : 7 wikis suivis, `title` seulement pour le namespace 0, événements sans
  `meta.id`, wiki, type ou heure écartés, un seul événement par `meta.id`. Pas de hachage : `user_hash`
  arrive déjà haché de Kafka.
- Redémarrage sans doublon : checkpoint HDFS `/checkpoints/flux_silver`, et écriture en `MERGE` sur
  `meta_id` (un lot rejoué n'ajoute rien). C'est une exception voulue à la règle 4 (écrasement de
  partition) : un job continu ne peut pas réécrire la journée en cours. Le silver batch (#16) peut
  toujours réécrire un jour entier ensuite.
- Un micro-lot toutes les 5 minutes : un commit Iceberg par lot, donc moins de petits fichiers et
  de snapshots qu'à 1 minute, et un `MERGE` qui ralentit moins vite.
- Pour changer `SHUFFLE_PARTITIONS` : supprimer le checkpoint.
- Ressources : le worker n'a que 1 Go d'exécuteurs. Ce job et celui des indicateurs (#22) se limitent
  eux-mêmes à 1 cœur et 512 Mo (`spark.cores.max`, `spark.executor.memory` dans le code), sinon le
  second job reste sans ressources. À vérifier avec `docker stats wikipulse-spark-worker` quand les
  deux tournent (plafond du conteneur : 2,5 Go).
- Limites connues : le job est lancé à la main (`docker exec -d`), donc il ne repart pas après un
  redémarrage de la machine (trous dans l'archive) ; et il n'y a ni compaction ni expiration des
  snapshots Iceberg. Les deux sont à traiter dans des issues séparées.

## Indicateurs temps réel et croisés (#22, #23)

Job continu : Kafka → fenêtres + watermark 10 min → Elasticsearch et `lake.gold.indicateurs_temps_reel`.
Indicateurs 1 à 3 (#22), puis 4 à 6 croisés avec l'historique (#23) : voir
[`docs/rapport/indicateurs-croises.md`](../docs/rapport/indicateurs-croises.md).

Une seule fois, les tables gold et leurs références (la référence de l'indicateur 4 demande l'archive du
flux, #14, et au moins une journée complète ; sans référence, les indicateurs 4 à 6 sont simplement absents) :

```bash
docker compose exec spark-worker /opt/spark/bin/spark-sql -f /opt/wikipulse/sql/gold_indicateurs.sql
docker compose exec spark-worker /opt/spark/bin/spark-submit \
  /opt/wikipulse/spark/batch/references_historiques.py --date 2026-12-18   # chaque jour (Airflow, #25)  ; --refs modifs : sans le gold étoile
bash serving/installer_modeles.sh                                          # modèles d'index Elasticsearch
```

Lancement du job (mêmes contournements Kafka que « Flux → silver » ci-dessus, tant que #5 n'est pas corrigé) :

```bash
docker exec -d -e KAFKA_BOOTSTRAP=kafka:29092 -e STREAMING_SORTIE=elasticsearch,iceberg wikipulse-spark-worker sh -c \
  "/opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4 \
   --conf spark.jars.ivy=/tmp/.ivy2 /opt/wikipulse/spark/streaming/streaming_job.py > /tmp/streaming_job.log 2>&1"
docker exec wikipulse-spark-worker grep -E "lot [0-9]+|ERROR|ignoré" /tmp/streaming_job.log
```

- `STREAMING_SORTIE=console` (défaut) affiche les lots sans rien écrire : pour essayer sans Elasticsearch.
- Un croisement dont la référence manque ou ne se lit pas est journalisé (`ignoré`) et ne coupe pas les
  indicateurs 1 à 3 ; il se rattrape au lot suivant.
- Ressources : quatre requêtes se partagent 1 cœur et 512 Mo (`RESSOURCES`). Si un lot dépasse 1 minute (`INTERVALLE`), le suivant
  attend : surveiller « Batch duration » dans l'interface Spark (`localhost:8080`) et allonger `INTERVALLE` au besoin.
- Redémarrage : le checkpoint HDFS reprend aux bons offsets ; Elasticsearch (`_id` déterministe) et Iceberg
  (`MERGE`) absorbent un lot rejoué sans doublon.
- Limite connue : un `MERGE` Iceberg par minute produit beaucoup de petits fichiers et de snapshots. À traiter
  par une maintenance (`rewrite_data_files`, `expire_snapshots`) dans une issue séparée.
