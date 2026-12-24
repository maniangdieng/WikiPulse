# Durée du traitement batch d'une journée de pageviews (#43)

## Conditions

- Date mesurée : **2026-11-04** (24 fichiers, de `010000` à J+1 `000000`), une seule mesure.
- Machine de développement x86_64 : Intel Core i3-6006U 2,00 GHz, 7,5 Go. **Pas la VM Oracle arm64.**
- Spark 4.1.4 : 1 exécuteur de 1 Go, 2 cœurs, pilote 512 Mo. HDFS : 1 DataNode, réplication 1.
- Les autres services tournaient pendant la mesure (Kafka, producteur, collecteur, Elasticsearch, catalogue REST).
- Ingestion : script de la PR #78 (pas encore fusionnée). Celui de `main` prend les fichiers 00 h à 23 h,
  que le chargement bronze refuse.
- Durées mesurées du lancement de la commande à sa fin. L'ingestion dépend du débit Internet.

## Mesures

| Étape | Issue | Durée (s) | Durée (min) |
|---|---|---|---|
| Téléchargement + dépôt HDFS | #11 | 1 053 | 17,6 |
| Chargement bronze | #12 | 730 | 12,2 |
| Bronze → silver | #15 | 2 975 | 49,6 |
| Silver → gold | #17 | 477 | 8,0 |
| **Total** | | **5 235** | **87,3 (1 h 27)** |

## Volumes

| Mesure | Valeur |
|---|---|
| Fichiers bruts (compressés) | 1,048 Go |
| Lignes bronze | 118 606 440 |
| Lignes silver | 67 317 250 (quarantaine : 0 ; hors wikis suivis : 51 289 190) |
| Lignes du fait gold | 67 317 250 |
| Entrepôt Iceberg après cette mesure (avec les données d'essai déjà présentes) | bronze 1,3 Go, silver 0,86 Go, gold 0,86 Go |

## Extrapolation (linéaire, donc optimiste)

| Période | Traitement total | Brut compressé | Lignes bronze |
|---|---|---|---|
| 14 jours (1er–14 novembre) | environ 20 h | environ 14,7 Go | environ 1,66 milliard |
| 21 jours (1er–21 novembre) | environ 31 h | environ 22 Go | environ 2,49 milliards |

`gold.dim_page` grossit à chaque jour chargé : l'étape gold risque de ralentir au fil de la période.

## Décision (18 décembre 2026)

**14 jours retenus (du 1er au 14 novembre 2026).** Une journée reste sous « quelques heures », mais 21 jours
demandent plus d'un jour de calcul en continu, sans marge pour une relance, et la VM n'a pas été mesurée.
14 jours restent très au-dessus du seuil de 1 Go de brut.

À refaire sur la VM dès qu'elle est disponible. Piste d'optimisation de l'étape silver : filtrer les wikis
non suivis avant la recherche des doublons (non mesurée).

## Références historiques avec 1 Go (#100, 24 décembre 2026)

Même machine de développement, avec les réglages du serveur DataPulse : 1 exécuteur de 1 Go (2 cœurs),
pilote 512 Mo, Spark 4.1.4.

| Étape | Données | Durée (s) | Résultat |
|---|---|---|---|
| `references_historiques --refs vues --date 2026-11-04` | 2 journées dans le fait gold (74 millions de lignes) | 296 | réussi : 12 337 067 lignes dans `ref_vues_pages`, 168 dans `ref_vues_horaires` |

Non mesuré : les 14 journées complètes, la référence du flux (`--refs modifs`, archive locale trop petite)
et le serveur DataPulse (Spark 4.1.1). Les tables de référence doivent exister avant le job
(`sql/gold_indicateurs.sql`).
