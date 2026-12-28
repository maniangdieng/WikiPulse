# airflow/dags/ — orchestration (@ashura-mane)

- `wikipulse_daily.py` : DAG quotidien ingestion → bronze → silver → gold → contrôles → Elasticsearch (#25)
- `wikipulse_creer_tables.py` : DAG manuel de création des tables Iceberg sur le serveur DataPulse (#32)
- contrôles qualité (#26) et capteur de fraîcheur du streaming (#27)

Paramétrage par `{{ ds }}`, `retries`, alertes ; les jobs Spark reçoivent `--date {{ ds }}`.
