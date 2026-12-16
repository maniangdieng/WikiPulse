-- Démonstration Iceberg : time travel et évolution de schéma (#18). Rejouable. À lancer depuis le worker :
--   docker compose exec spark-worker /opt/spark/bin/spark-sql -f /opt/wikipulse/sql/iceberg_demo.sql
-- Prérequis : gold chargée (spark/batch/silver_to_gold.py).

SELECT current_timestamp() AS date_de_la_demo;

-- 1. Quels instantanés existent ? Chaque écriture du job gold en crée un (operation = append, overwrite…).
SELECT committed_at, snapshot_id, operation FROM lake.gold.fait_consultation.snapshots ORDER BY committed_at;

-- Le premier instantané, gardé dans des variables : VERSION AS OF n'accepte pas de sous-requête,
-- on construit donc la requête avec EXECUTE IMMEDIATE.
DECLARE OR REPLACE VARIABLE premier BIGINT;
DECLARE OR REPLACE VARIABLE instant STRING;
SET VAR premier = (SELECT min_by(snapshot_id, committed_at) FROM lake.gold.fait_consultation.snapshots);
SET VAR instant = (SELECT CAST(min(committed_at) AS STRING) FROM lake.gold.fait_consultation.snapshots);

-- 2. Combien de lignes aujourd'hui, puis juste après le premier chargement (par numéro, puis par date) ?
SELECT count(*) AS lignes_actuelles FROM lake.gold.fait_consultation;
EXECUTE IMMEDIATE 'SELECT count(*) AS lignes_version_as_of FROM lake.gold.fait_consultation VERSION AS OF ' || premier;
EXECUTE IMMEDIATE "SELECT count(*) AS lignes_timestamp_as_of FROM lake.gold.fait_consultation TIMESTAMP AS OF '" || instant || "'";

-- 3. Évolution de schéma, sur une copie pour ne pas modifier l'étoile gold.
CREATE NAMESPACE IF NOT EXISTS lake.demo;
DROP TABLE IF EXISTS lake.demo.dim_wiki PURGE;
CREATE TABLE lake.demo.dim_wiki USING iceberg AS SELECT wiki, langue, nom FROM lake.gold.dim_wiki;

-- Les fichiers de données avant l'ajout de colonne.
SELECT file_path, record_count FROM lake.demo.dim_wiki.files ORDER BY file_path;

ALTER TABLE lake.demo.dim_wiki ADD COLUMN famille STRING COMMENT 'famille de langues';

-- Mêmes fichiers : seules les métadonnées ont changé. Les anciennes lignes se lisent avec famille = NULL.
SELECT file_path, record_count FROM lake.demo.dim_wiki.files ORDER BY file_path;
SELECT * FROM lake.demo.dim_wiki ORDER BY wiki;

-- Une nouvelle ligne utilise la colonne ; les anciens et le nouveau fichier se lisent ensemble.
INSERT INTO lake.demo.dim_wiki VALUES ('itwiki', 'it', 'Italien', 'romane');
SELECT * FROM lake.demo.dim_wiki ORDER BY wiki;

-- La version d'avant l'ajout reste lisible, avec l'ancien schéma (sans famille, sans itwiki).
SET VAR premier = (SELECT min_by(snapshot_id, committed_at) FROM lake.demo.dim_wiki.snapshots);
EXECUTE IMMEDIATE 'SELECT * FROM lake.demo.dim_wiki VERSION AS OF ' || premier || ' ORDER BY wiki';
