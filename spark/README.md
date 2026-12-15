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
