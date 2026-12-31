-- Tables Iceberg de la zone bronze (#12) : les fichiers bruts, sans aucune transformation.
-- À lancer une fois depuis le worker :
--   docker compose exec spark-worker /opt/spark/bin/spark-sql -f /opt/wikipulse/sql/bronze.sql
--
-- ts = début de l'heure couverte, lue dans le nom du fichier (et non dans la ligne) : charger une date
-- ne réécrit ainsi que sa propre partition, même si un événement est arrivé en retard.
-- Pageviews : l'heure du nom est la FIN de la période, donc ts = heure du fichier - 1 h.
-- Partitionnement caché days(ts) : on charge, relit et purge jour par jour. Les requêtes filtrent
-- sur ts, sans colonne de partition à gérer. hours(ts) ferait 24 fois plus de petits fichiers.

CREATE NAMESPACE IF NOT EXISTS lake.bronze;

-- Ligne des fichiers Pageviews : « code_domaine titre nb_vues taille_réponse ».
CREATE TABLE IF NOT EXISTS lake.bronze.pageviews (
    ligne STRING,
    ts    TIMESTAMP
) USING iceberg
PARTITIONED BY (days(ts))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Événement EventStreams brut : contient des pseudonymes et des IP en clair.
-- Accès restreint, rétention 30 jours (purge à la fin de load_bronze_recentchange.py).
CREATE TABLE IF NOT EXISTS lake.bronze.recentchange (
    json STRING,
    ts   TIMESTAMP
) USING iceberg
PARTITIONED BY (days(ts))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
