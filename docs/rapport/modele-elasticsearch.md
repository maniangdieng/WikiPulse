# Modèle de données Elasticsearch (#24)

Matière du chapitre 8 du rapport. Le modèle part des requêtes du tableau de bord (`dashboard/`), pas des tables Iceberg.

## Ce que le tableau de bord demande

| Requête | Forme | Conséquence sur le modèle |
|---|---|---|
| Séries temporelles par wiki (ind1, ind2, ind4, ind6) | `date_histogram` sur la fenêtre, `terms` sur le wiki, `sum`/`avg`/`max` | `fenetre_debut` en `date`, `wiki` en `keyword`, mesures numériques |
| « Dernière fenêtre » par page (ind3, ind5) | filtre sur `fenetre_debut`, `terms` sur le titre trié par `max` | `titre.keyword` pour agréger, un document par (fenêtre, wiki, page) |
| Recherche d'un article par titre | `match` sur le titre | `titre` en `text` **et** en `keyword` (sous-champ) |
| Classements et répartitions par jour (ind7, ind8, ind9) | filtre sur `indicateur` et `wiki`, `terms` sur le rang, l'accès, l'heure | champs de dimension en `keyword` ou `integer`, un index par jour |
| Rien d'autre | pas de jointure, pas de transaction | Elasticsearch suffit : aucune relation à représenter |

## Index

| Famille | Index (un par jour) | Alias de lecture | Indicateurs | Écrit par |
|---|---|---|---|---|
| `temps-reel` | `wikipulse-temps-reel-AAAA.MM.JJ` | `wikipulse-temps-reel` | 1, 2, 3 | `streaming_job.py` |
| `croise` | `wikipulse-croise-AAAA.MM.JJ` | `wikipulse-croise` | 4, 5, 6 | `streaming_job.py` |
| `batch` | `wikipulse-batch-AAAA.MM.JJ` (jour des consultations) | `wikipulse-batch` | 7, 8, 9 | `serving/load_gold.py` |

- **Un index par jour** : un jour se supprime en une opération (rétention) sans réindexer, et les requêtes récentes ne
  touchent qu'un ou deux petits index. 1 shard, 0 réplique : un seul nœud, tas de 1 Go.
- **`dynamic: strict`** : un champ absent du mapping fait échouer l'écriture au lieu de créer un champ au hasard, ce qui
  protège aussi la confidentialité (aucun identifiant ne peut entrer par erreur).
- **Un document par indicateur et par clé**, le champ `indicateur` (ind1…ind9) distingue les familles dans un même index.
  `tests/test_serving_batch.py` vérifie que chaque champ utilisé par une requête du tableau de bord existe dans le mapping.

## Identifiants et idempotence

`_id` = SHA-1 de la clé du document : (indicateur, début de fenêtre, wiki[, titre]) pour le temps réel, (indicateur, jour,
wiki, rang | accès | heure) pour le batch. Une fenêtre recalculée par le streaming, un lot rejoué après un redémarrage ou une date
rechargée avec `load_gold.py` **remplacent** le document : aucun doublon. Pour l'indicateur 7 l'identifiant porte sur le
**rang** et non sur le titre : si le classement change à un rechargement, le rang 1 est remplacé et aucune ancienne page
ne reste en double.

## Indicateur 7 : une seule définition d'un « article »

Le top 20 est lu dans `gold.top_pages_jour` (les 100 pages les plus vues par wiki et par jour, écrites par `silver_to_gold.py`),
avec le même filtre que la requête 1 de `sql/analytique.sql` (#19) : pages d'accueil de chaque langue, espaces de noms
(Spécial, Utilisateur, Wikipédia, Fichier, Catégorie, Modèle…) et pages de discussion. Le SQL et le tableau de bord donnent
donc le même classement. `tests/test_serving_batch.py` compare le filtre de `serving/load_gold.py` aux littéraux du fichier SQL :
si l'un change sans l'autre, le test échoue. Lire une petite table évite aussi de regrouper les millions de pages de la journée
depuis la table de faits (le calcul qui prenait 595 s dans #19).

## Rétention

`serving/purger_index.py` supprime selon la date **du nom** de l'index : temps réel et croisés 14 jours, batch 120 jours
(la fenêtre de correction court de J à J+30). Seuls les noms `wikipulse-<famille>-AAAA.MM.JJ` sont concernés. À planifier
dans le DAG quotidien (#25).

## Pourquoi Elasticsearch (lien avec la matrice de décision, #9)

Agrégations sur séries temporelles, recherche plein texte sur les titres et lecture par Kibana : le modèle d'accès est
celui d'Elasticsearch. Cassandra imposerait de connaître les requêtes par clé de partition et n'a pas de recherche par titre ;
MongoDB n'apporterait pas d'intégration native à Kibana. Compromis assumé : pas de cohérence forte (CAP, on choisit
disponibilité et partitionnement), acceptable pour des indicateurs recalculés en continu.

## Critères d'acceptation : comment les vérifier

- *Recharger une date ne crée pas de doublon* : lancer `load_gold.py --date D` deux fois, puis
  `GET wikipulse-batch/_count` ne change pas.
- *Requêtes en moins d'1 s* : `python serving/mesurer_requetes.py` sur la plateforme chargée ; joindre la sortie
  horodatée à l'issue.
