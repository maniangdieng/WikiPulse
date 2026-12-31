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
PARTITIONED BY (days(ts))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Lignes des wikis suivis rejetées : nombre_de_champs, titre_vide, nombre_invalide, doublon.
CREATE TABLE IF NOT EXISTS lake.quarantine.pageviews (
    ligne       STRING,
    ts          TIMESTAMP,
    motif_rejet STRING
) USING iceberg
PARTITIONED BY (days(ts))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Événements des 7 wikis suivis, sans pseudonyme ni IP (#16).
CREATE TABLE IF NOT EXISTS lake.silver.recentchange (
    ts        TIMESTAMP,  -- heure de l'événement (UTC)
    wiki      STRING,
    type      STRING,     -- edit, new, log, categorize
    namespace INT,
    title     STRING,     -- articles seulement (namespace 0), vide ailleurs
    bot       BOOLEAN,
    user_hash STRING,     -- HMAC-SHA256 du pseudonyme ou de l'IP
    meta_id   STRING
) USING iceberg
PARTITIONED BY (days(ts))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Rejets : champ_obligatoire_absent, doublon. Pas de ligne brute (données personnelles).
CREATE TABLE IF NOT EXISTS lake.quarantine.recentchange (
    meta_id     STRING,
    ts          TIMESTAMP,
    motif_rejet STRING
) USING iceberg
PARTITIONED BY (days(ts))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
