-- Tables gold des indicateurs temps réel et de leurs références historiques (#22, #23).
-- À lancer une fois depuis le worker :
--   docker compose exec spark-worker /opt/spark/bin/spark-sql -f /opt/wikipulse/sql/gold_indicateurs.sql
-- (sql/gold.sql, qui crée le schéma en étoile des consultations, appartient à #17.)

CREATE NAMESPACE IF NOT EXISTS lake.gold;

-- Agrégats fenêtrés du streaming : une ligne par indicateur, fenêtre, wiki (et page pour ind3 et ind5).
-- Écrite par spark/streaming/streaming_job.py (MERGE : une fenêtre recalculée remplace sa ligne).
-- Table large : chaque indicateur ne remplit que ses colonnes, les autres restent nulles.
--   ind1 : nb_modifications                           ind4 : + moyenne_historique, ecart_pct, reference, nb_jours_historique
--   ind2 : nb_total, nb_bots, nb_humains, part_bots   ind5 : + vues_moyennes_jour, nb_jours_historique
--   ind3 : titre, nb_modifications                    ind6 : + vues_historiques_heure, modifs_pour_100k_vues, nb_jours_historique
-- Aucun pseudonyme ni identifiant d'utilisateur : uniquement des comptages.
CREATE TABLE IF NOT EXISTS lake.gold.indicateurs_temps_reel (
    indicateur             STRING,     -- ind1 … ind6
    fenetre_debut          TIMESTAMP,  -- début de la fenêtre (UTC)
    fenetre_fin            TIMESTAMP,
    wiki                   STRING,
    titre                  STRING,     -- ind3 et ind5 seulement
    nb_modifications       BIGINT,
    nb_total               BIGINT,
    nb_bots                BIGINT,
    nb_humains             BIGINT,
    part_bots              DOUBLE,
    moyenne_historique     DOUBLE,     -- ind4 : modifications par minute, moyenne de la même heure
    ecart_pct              DOUBLE,     -- ind4 : (en direct - moyenne) / moyenne x 100
    reference              STRING,     -- ind4 : jour_semaine ou toutes_journees (repli)
    nb_jours_historique    INT,        -- jours d'historique utilisés pour la référence
    vues_moyennes_jour     DOUBLE,     -- ind5 : vues par jour de la page, moyenne sur l'historique
    vues_historiques_heure DOUBLE,     -- ind6 : vues d'un wiki pendant la même heure, moyenne
    modifs_pour_100k_vues  DOUBLE      -- ind6 : intensité éditoriale
) USING iceberg
PARTITIONED BY (days(fenetre_debut))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Référence de l'indicateur 4 : modifications par minute selon wiki, jour de semaine et heure.
-- Construite depuis lake.silver.recentchange (archive du flux, #14) par
-- spark/batch/references_historiques.py. Une ligne par (wiki, jour_semaine, heure).
CREATE TABLE IF NOT EXISTS lake.gold.ref_modifs_horaires (
    wiki                    STRING,
    jour_semaine            INT,     -- 1 = lundi … 7 = dimanche (comme gold.dim_temps)
    heure                   INT,     -- 0 … 23 (UTC)
    nb_jours_jour_semaine   INT,     -- jours d'archive pour ce jour de semaine et cette heure
    moyenne_jour_semaine    DOUBLE,  -- modifications par minute, même jour de semaine
    nb_jours_total          INT,     -- jours d'archive pour cette heure, tous jours confondus
    moyenne_toutes_journees DOUBLE   -- repli quand nb_jours_jour_semaine < 2
) USING iceberg
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Référence de l'indicateur 5 : vues moyennes par jour de chaque page (depuis gold.fait_consultation).
-- `titre` est normalisé (underscores, sans pourcentage) pour se joindre au titre du flux.
CREATE TABLE IF NOT EXISTS lake.gold.ref_vues_pages (
    wiki               STRING,
    titre              STRING,
    vues_totales       BIGINT,
    nb_jours           INT,
    vues_moyennes_jour DOUBLE
) USING iceberg
PARTITIONED BY (wiki)
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');

-- Référence de l'indicateur 6 : vues moyennes d'un wiki pendant une heure du jour.
CREATE TABLE IF NOT EXISTS lake.gold.ref_vues_horaires (
    wiki                 STRING,
    heure                INT,     -- 0 … 23 (UTC)
    nb_jours             INT,
    vues_moyennes_heure  DOUBLE
) USING iceberg
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20');
