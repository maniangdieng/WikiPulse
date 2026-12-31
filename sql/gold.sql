-- Zone gold : schéma en étoile des consultations (#17). À lancer une fois depuis le worker :
--   docker compose exec spark-worker /opt/spark/bin/spark-sql -f /opt/wikipulse/sql/gold.sql
-- Les clés id_* sont des hash xxhash64 de la valeur naturelle (calculés par spark/batch/silver_to_gold.py).

CREATE NAMESPACE IF NOT EXISTS lake.gold;

-- Une ligne par heure.
CREATE TABLE IF NOT EXISTS lake.gold.dim_temps (
    ts           TIMESTAMP,  -- début de l'heure (UTC), clé
    date         DATE,
    annee        INT,
    mois         INT,
    jour         INT,
    heure        INT,
    jour_semaine INT,        -- 1 = lundi … 7 = dimanche
    est_weekend  BOOLEAN
) USING iceberg
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Les 7 Wikipédias suivies.
CREATE TABLE IF NOT EXISTS lake.gold.dim_wiki (
    id_wiki BIGINT,  -- clé
    wiki    STRING,  -- frwiki, enwiki…
    langue  STRING,  -- fr, en…
    nom     STRING   -- Français, Anglais…
) USING iceberg
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Type d'accès : desktop ou mobile-web.
CREATE TABLE IF NOT EXISTS lake.gold.dim_acces (
    id_acces BIGINT,  -- clé
    acces    STRING
) USING iceberg
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Une ligne par page vue au moins une fois (ajout seul : une page n'est jamais supprimée).
CREATE TABLE IF NOT EXISTS lake.gold.dim_page (
    id_page BIGINT,  -- clé, hash de (wiki, titre)
    wiki    STRING,
    titre   STRING
) USING iceberg
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Une ligne par heure, wiki, accès et page. ts relie le fait à dim_temps.
-- Partitionnement caché days(ts) : Iceberg déduit le jour de ts, les requêtes filtrées sur une
-- date ne lisent que ce jour, et le job réécrit un jour sans toucher aux autres (idempotence).
-- Le jour plutôt que l'heure : ~20 Go sur 21 jours, une partition par heure serait trop petite.
CREATE TABLE IF NOT EXISTS lake.gold.fait_consultation (
    ts                  TIMESTAMP,
    id_wiki             BIGINT,
    id_page             BIGINT,
    id_acces            BIGINT,
    count_views         BIGINT,
    total_response_size BIGINT
) USING iceberg
PARTITIONED BY (days(ts))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Les 100 pages les plus vues par wiki et par jour, calculées une fois par le batch (#19) :
-- regrouper des millions de pages prend plusieurs minutes, la requête 1 lit cette petite table.
CREATE TABLE IF NOT EXISTS lake.gold.top_pages_jour (
    date  DATE,
    wiki  STRING,
    titre STRING,
    vues  BIGINT
) USING iceberg
PARTITIONED BY (date)
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
