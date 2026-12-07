# GRADING – Groupe 3 – Thème T3

> Fiche obligatoire pour le correcteur. À compléter avant le rendu (issue « Rédiger GRADING.md »).

## Accès (identifiants : annexe confidentielle du rapport)

| Interface | URL | Compte | Rubriques |
|---|---|---|---|
| Tableau de bord (Kibana) | https://<domaine>/dashboard | correcteur | R6, R9 |
| Airflow | https://<domaine>/airflow | correcteur | R2, R8 |
| Kafka UI (Kafdrop) | https://<domaine>/kafka | correcteur | R3 |
| Spark / HDFS UI | https://<domaine>/spark | correcteur | R5 |
| API (bonus) | https://<domaine>/api/health | – | Bonus |

## Dernière sortie de verify.sh (horodatée)

```
<à compléter>
```

## Requêtes de vérification (résultat attendu)

1. `SHOW TABLES IN gold;` -> `fait_consultation`, `dim_temps`, `dim_wiki`, `dim_page`, `dim_acces`
2. `SELECT COUNT(*) FROM gold.fait_consultation;` -> ~N lignes
3. `SELECT * FROM gold.fait_consultation.snapshots;` -> >= 2 instantanés
4. `SELECT COUNT(*) FROM gold.fait_consultation VERSION AS OF <id>;` -> time travel
5. Requête Elasticsearch : `<commande>` -> données de moins de 5 min

## Où trouver chaque exigence

| Exigence | Fichier(s) |
|---|---|
| Étape 1 | `airflow/dags/...`, `ingestion/...` |
| Étape 2 | `ingestion/producer.py` |
| ... | ... |
