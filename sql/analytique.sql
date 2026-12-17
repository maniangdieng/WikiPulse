-- Requêtes analytiques sur le schéma en étoile gold (#19). Lecture seule, à lancer depuis le worker :
--   docker compose exec spark-worker /opt/spark/bin/spark-sql -f /opt/wikipulse/sql/analytique.sql
-- Les heures sont en UTC. La période couverte est celle des jours chargés en gold.
-- Les fichiers Pageviews n'isolent pas les applications mobiles : seuls desktop et mobile-web existent.

-- 1. Indicateur 7 : quels sont les 20 articles les plus consultés, par wiki et par jour ?
-- Lecture : rang 1 = article le plus lu du wiki ce jour-là (ordinateur et mobile additionnés).
-- Les pages d'accueil et les pages techniques (Special:, User:, Wikipedia:…) sont écartées : ce ne
-- sont pas des articles. La liste des préfixes couvre les 7 langues suivies.
SELECT date, wiki, rang, titre, vues
FROM (
    SELECT c.date, c.wiki, p.titre, c.vues,
           ROW_NUMBER() OVER (PARTITION BY c.date, c.wiki ORDER BY c.vues DESC, p.titre) AS rang
    FROM (
        -- Étape 1 : sur les seuls identifiants (rapide), les 100 pages les plus vues par wiki et par jour.
        SELECT date, wiki, id_page, vues
        FROM (
            SELECT t.date, w.wiki, f.id_page, SUM(f.count_views) AS vues,
                   ROW_NUMBER() OVER (PARTITION BY t.date, w.wiki
                                      ORDER BY SUM(f.count_views) DESC) AS r
            FROM lake.gold.fait_consultation f
            JOIN lake.gold.dim_temps t ON t.ts = f.ts
            JOIN lake.gold.dim_wiki w ON w.id_wiki = f.id_wiki
            GROUP BY t.date, w.wiki, f.id_page
        )
        WHERE r <= 100
    ) c
    JOIN lake.gold.dim_page p ON p.id_page = c.id_page
    -- Étape 2 : sur ces 100 candidats seulement, on écarte les pages qui ne sont pas des articles.
    WHERE p.titre NOT IN ('-', 'Main_Page', 'Wikipédia:Accueil_principal', 'Wikipedia:Portada',
                          'Wikipedia:Hauptseite', 'الصفحة_الرئيسة', 'Wikipédia:Página_principal',
                          'Xët_wu_njëkk')
      AND p.titre NOT RLIKE '(?i)^(special|spécial|especial|spezial|خاص|jagleel|user|utilisateur|usuario|usuário|usuário\\(a\\)|benutzer|مستخدم|jëfandikukat|wikipedia|wikipédia|ويكيبيديا|file|fichier|archivo|datei|ficheiro|ملف|dencukaay|portal|portail|بوابة|category|catégorie|categoría|categoria|kategorie|تصنيف|wàll|help|aide|ayuda|ajuda|hilfe|template|modèle|plantilla|predefinição|vorlage|قالب|royuwaay):'
      -- Pages de discussion, simples (Talk:) ou composées (User_talk:, Benutzer_Diskussion:…).
      AND p.titre NOT RLIKE '(?i)^[^:]*(talk|discussion|discusión|discussão|diskussion|نقاش|waxtaan)[^:]*:'
)
WHERE rang <= 20
ORDER BY date, wiki, rang;

-- 2. Indicateur 8 : comment les consultations se répartissent-elles entre ordinateur et mobile web ?
-- Lecture : part_pct = part du support dans les vues du wiki (les deux lignes d'un wiki font 100).
SELECT w.wiki, a.acces, SUM(f.count_views) AS vues,
       ROUND(100 * SUM(f.count_views) / SUM(SUM(f.count_views)) OVER (PARTITION BY w.wiki), 1) AS part_pct
FROM lake.gold.fait_consultation f
JOIN lake.gold.dim_wiki w ON w.id_wiki = f.id_wiki
JOIN lake.gold.dim_acces a ON a.id_acces = f.id_acces
GROUP BY w.wiki, a.acces
ORDER BY w.wiki, a.acces;

-- 3. Indicateur 9 : carte de chaleur heure × jour de semaine pour fr, en et wo.
-- Lecture : une ligne = une case de la carte (jour_semaine : 1 = lundi … 7 = dimanche).
-- vues_moyennes = moyenne sur les dates chargées qui tombent ce jour-là, pour que deux lundis
-- contre un seul mardi ne faussent pas la comparaison.
SELECT w.wiki, t.jour_semaine, t.heure,
       ROUND(SUM(f.count_views) / COUNT(DISTINCT t.date)) AS vues_moyennes
FROM lake.gold.fait_consultation f
JOIN lake.gold.dim_temps t ON t.ts = f.ts
JOIN lake.gold.dim_wiki w ON w.id_wiki = f.id_wiki
WHERE w.wiki IN ('frwiki', 'enwiki', 'wowiki')
GROUP BY w.wiki, t.jour_semaine, t.heure
ORDER BY w.wiki, t.jour_semaine, t.heure;

-- 4. Question métier 3 : à quelles heures chaque langue est-elle consultée, et sur quel support ?
-- Lecture : part_mobile_pct = part du mobile web à cette heure ; vues = volume de l'heure, cumulé
-- sur la période. Le pic de chaque langue reflète surtout le fuseau horaire de ses lecteurs.
SELECT w.langue, t.heure, SUM(f.count_views) AS vues,
       ROUND(100 * SUM(IF(a.acces = 'mobile-web', f.count_views, 0)) / SUM(f.count_views), 1)
           AS part_mobile_pct
FROM lake.gold.fait_consultation f
JOIN lake.gold.dim_temps t ON t.ts = f.ts
JOIN lake.gold.dim_wiki w ON w.id_wiki = f.id_wiki
JOIN lake.gold.dim_acces a ON a.id_acces = f.id_acces
GROUP BY w.langue, t.heure
ORDER BY w.langue, t.heure;

-- 5. Consulte-t-on davantage Wikipédia en semaine ou le week-end ?
-- Lecture : vues_par_jour = moyenne quotidienne du wiki pour ce type de jour.
SELECT w.wiki, IF(t.est_weekend, 'week-end', 'semaine') AS type_jour,
       COUNT(DISTINCT t.date) AS nb_jours,
       ROUND(SUM(f.count_views) / COUNT(DISTINCT t.date)) AS vues_par_jour
FROM lake.gold.fait_consultation f
JOIN lake.gold.dim_temps t ON t.ts = f.ts
JOIN lake.gold.dim_wiki w ON w.id_wiki = f.id_wiki
GROUP BY w.wiki, t.est_weekend
ORDER BY w.wiki, type_jour;
