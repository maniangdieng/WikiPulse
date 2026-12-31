-- Rétention des métadonnées Iceberg sur les tables DÉJÀ créées (consigne plateforme DataPulse).
--
-- Les scripts de création (bronze/silver/gold/gold_indicateurs) portent désormais ces propriétés
-- sur chaque CREATE TABLE. Mais « CREATE ... IF NOT EXISTS » ne modifie pas une table existante :
-- les tables créées avant cet ajout doivent être mises en conformité par un ALTER. C'est le rôle,
-- unique, de ce script. Important à passer AVANT la reprise du streaming (commits par minute :
-- sans rétention, le disque se remplit de vieux fichiers metadata.json).
--
-- À lancer une fois (common/sql.py réécrit lake.<zone> en lake.g3_<zone>, et lake.quarantine en
-- lake.g3_silver.<table>_quarantaine) :
--   GROUPE=g3 spark-submit /opt/datapulse/groupes/g3/common/sql.py \
--       /opt/datapulse/groupes/g3/sql/retention_tables_existantes.sql

ALTER TABLE lake.bronze.pageviews SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.bronze.recentchange SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

ALTER TABLE lake.silver.pageviews SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.silver.recentchange SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

ALTER TABLE lake.quarantine.pageviews SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.quarantine.recentchange SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

ALTER TABLE lake.gold.dim_temps SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.gold.dim_wiki SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.gold.dim_acces SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.gold.dim_page SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.gold.fait_consultation SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.gold.top_pages_jour SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.gold.indicateurs_temps_reel SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.gold.ref_modifs_horaires SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.gold.ref_vues_pages SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
ALTER TABLE lake.gold.ref_vues_horaires SET TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
