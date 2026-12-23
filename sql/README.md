# sql/ — DDL Iceberg et requêtes analytiques

- `bronze.sql`, `silver.sql`, `gold.sql` : création des tables (#12, #15-#17) — @Yahyadrame
- `iceberg_demo.sql` : time travel et évolution de schéma (#18)
- `analytique.sql` : au moins 5 requêtes commentées (#19)
- `requetes_sql.ipynb` : les mêmes requêtes pour le JupyterHub du serveur DataPulse (#100) ; toute modification
  des deux scripts ci-dessus doit y être reportée (vérifié par `tests/test_notebook_sql.py`)

Chaque requête est précédée d'un commentaire : question posée, lecture du résultat.
