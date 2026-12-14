-- Tables Iceberg silver et quarantaine des pageviews (#15). À lancer une fois depuis le worker :
--   docker compose exec spark-worker /opt/spark/bin/spark-sql -f /opt/wikipulse/sql/silver.sql

CREATE NAMESPACE IF NOT EXISTS lake.silver;
CREATE NAMESPACE IF NOT EXISTS lake.quarantine;

-- Une ligne par heure, wiki, accès et page (7 wikis suivis).
CREATE TABLE IF NOT EXISTS lake.silver.pageviews (
    ts                  TIMESTAMP,  -- début de l'heure couverte (UTC)
    wiki                STRING,     -- frwiki, enwiki…
    acces               STRING,     -- desktop | mobile-web
    page_title          STRING,
    count_views         BIGINT,
    total_response_size BIGINT
) USING iceberg
PARTITIONED BY (days(ts));

-- Lignes des wikis suivis rejetées : nombre_de_champs, titre_vide, nombre_invalide, doublon.
CREATE TABLE IF NOT EXISTS lake.quarantine.pageviews (
    ligne       STRING,
    ts          TIMESTAMP,
    motif_rejet STRING
) USING iceberg
PARTITIONED BY (days(ts));
