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
