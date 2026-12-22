# Indicateurs croisés flux × historique (#23)

Matière du chapitre 7 du rapport (job de streaming) et de la question métier 2. Code :
[`spark/streaming/croises.py`](../../spark/streaming/croises.py) (calcul),
[`spark/streaming/streaming_job.py`](../../spark/streaming/streaming_job.py) (branchement),
[`spark/batch/references_historiques.py`](../../spark/batch/references_historiques.py) (références).

## Principe : jointure stream-statique légère

Le streaming ne rejoue jamais l'historique. Un job batch quotidien le **pré-agrège** dans trois petites tables gold
(« références ») ; à chaque micro-lot (une minute), le job joint le lot (quelques centaines de lignes) à la référence
relue dans Iceberg. Le calcul reste léger sur 2 OCPU, et la logique est testable sans cluster : ce sont des
fonctions `DataFrame -> DataFrame`.

```
silver.recentchange (archive du flux, #14) ──► ref_modifs_horaires ─┐
gold.fait_consultation + dim_page ──────────► ref_vues_pages ───────┼─► jointure par micro-lot ─► ES + Iceberg
gold.fait_consultation + dim_wiki ──────────► ref_vues_horaires ────┘
Kafka ─► fenêtres (ind1, ind3, heure) ───────────────────────────────┘
```

Les indicateurs 4 et 5 se calculent dans le micro-lot de l'indicateur 1 et de l'indicateur 3 : ils n'ajoutent ni état
Spark ni checkpoint. Seul l'indicateur 6 demande une agrégation propre (fenêtre d'une heure, pas d'une minute :
7 wikis × environ 70 fenêtres ouvertes, soit un état négligeable).

## Indicateur 4 : modifications par minute contre la moyenne historique

- **En direct** : `nb_modifications` de l'indicateur 1 (types `edit` et `new`, tous espaces de noms, fenêtre d'une minute).
- **Référence** : pour (wiki, jour de semaine, heure UTC),
  `moyenne = total des modifications / (60 × nombre de jours d'archive qui couvrent cette heure)`.
  On divise par les jours **couverts** et non par les jours où le wiki a modifié quelque chose : une heure creuse sur
  `wowiki` compte pour zéro. Une heure compte comme couverte si le flux y a produit des événements pendant au moins
  45 minutes différentes (`MINUTES_COUVERTES_MIN`) : le premier jour de collecte, démarré en cours de journée, ou une
  coupure ne font donc pas baisser la moyenne.
- **Écart** : `ecart_pct = (en direct − moyenne) / moyenne × 100`, arrondi à 0,1. Nul si la moyenne est nulle.
- **Repli (retour de l'enseignante)** : tant que le jour de semaine a **moins de 2 occurrences** dans l'archive
  (`MIN_OCCURRENCES`), on utilise la moyenne de la même heure **tous jours confondus**. Le document indique
  `reference = "jour_semaine"` ou `"toutes_journees"` et `nb_jours_historique` (jours utilisés pour la moyenne).
  Avec 14 jours d'archive, chaque jour de semaine a 2 occurrences : le repli disparaît de lui-même.
- Un wiki sans référence pour cette heure n'a pas d'indicateur 4 (inner join).

Limite : en mode `update`, la fenêtre de la minute en cours est publiée à chaque lot avec un compte partiel ; l'écart
est donc transitoirement trop bas et converge à la fin de la minute (le document est remplacé, `_id` déterministe).
Le tableau de bord affiche donc des moyennes sur plusieurs minutes ou la dernière minute terminée plutôt que la minute en cours.

## Indicateur 5 : pages les plus modifiées et leurs vues historiques

- **En direct** : lignes de l'indicateur 3 (fenêtre de 15 min, pas d'une minute, articles des 7 wikis suivis). Dans un lot,
  on retient les pages à au moins 2 modifications et les 20 premières par (fenêtre, wiki).
- **Référence** : `ref_vues_pages` = vues moyennes par jour de chaque page sur l'historique Pageviews
  (`somme des vues / nombre de jours distincts de gold.fait_consultation`, 14 jours ici). Pour éviter de joindre des
  millions de pages, on ne lit que les titres du lot (`titre IN (…)`, filtre poussé dans Iceberg).
- **Titres** : le flux écrit « Jean Dupont », Pageviews « Jean_Dupont » ou « Caf%C3%A9 ». Les deux côtés sont ramenés
  à la forme sans pourcentage et avec underscores (`cle_titre`, `cle_titre_pageviews`) ; les titres qui ne diffèrent que
  par l'encodage sont additionnés.
- **Jointure externe** : une page absente de l'historique est conservée avec `vues_moyennes_jour` nul. C'est le signal
  « sujet apparu récemment » de la question métier 2. Une page très modifiée *et* très lue est un article d'actualité ou
  déjà populaire.

## Indicateur 6 : intensité éditoriale

`modifs_pour_100k_vues = modifications des 60 dernières minutes / vues moyennes de la même heure × 100 000`.

- **Modifications de la dernière heure** : fenêtre d'une heure, pas d'une minute, par wiki suivi.
- **Vues à la même heure** : `ref_vues_horaires` = vues d'un wiki (desktop + mobile-web, toutes pages) pendant une heure
  du jour, moyennées sur les jours d'historique. Pour une fenêtre qui chevauche deux heures (10 h 05 → 11 h 05),
  on prend l'heure de la dernière minute couverte (11 h).
- Comparable entre wikis de tailles très différentes (le dénominateur absorbe l'écart de trafic entre `enwiki` et `wowiki`).

## Cas limites traités et testés

| Cas | Comportement | Test |
|---|---|---|
| Jour de semaine à 1 occurrence | repli `toutes_journees` | `test_ind4_repli_toutes_journees_sous_deux_occurrences` |
| Exactement 2 occurrences | `jour_semaine` | `test_ind4_exactement_deux_occurrences_suffisent` |
| Lundi / dimanche | 1 et 7, comme `dim_temps` | `test_ind4_jour_de_semaine_commence_le_lundi` |
| Moyenne nulle | écart nul, pas de division par zéro | `test_ind4_wiki_sans_reference_ecarte_et_moyenne_nulle_sans_ecart` |
| Heure à moitié couverte | ignorée dans la référence | `test_heure_partiellement_couverte_ignoree` |
| Page sans historique | gardée, vues nulles | `test_ind5_ajoute_les_vues_et_garde_les_pages_sans_historique` |
| Titres encodés différemment | fusionnés | `test_vues_par_page_moyenne_sur_les_jours_et_titres_normalises` |
| Référence illisible | croisement ignoré et journalisé, indicateurs 1 à 3 intacts | `test_croisement_en_echec_ne_coupe_pas_l_indicateur_de_base` |

## Ce qui reste à vérifier sur la plateforme

Les tests tournent sur une SparkSession locale, sans Iceberg ni Elasticsearch. À confirmer sur le cluster, avec des
captures horodatées pour le rapport : le `MERGE` Iceberg, la durée d'un lot de chaque requête (1 cœur partagé), la
forme réelle des titres dans `silver.pageviews` (encodage `%XX` ou non), et l'apparition des indicateurs 4 à 6 dans
Elasticsearch en moins de 2 minutes.
