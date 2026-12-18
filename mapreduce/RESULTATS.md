# Comparaison MapReduce / Spark : vues par wiki sur une journée de pageviews (#20)

## Indicateur et données

Somme des vues par wiki suivi (`fr`, `en`, `es`, `de`, `ar`, `pt`, `wo`, bureau et mobile) sur les fichiers
bronze `/datalake/bronze/pageviews/date=2026-11-01/*.gz`.
Volume : 2 fichiers horaires, 99,7 Mo compressés (la partition ne contient pas les 24 heures sur cette machine).

## Conditions

- Machine de développement x86_64 : Intel(R) Core(TM) i3-6006U CPU @ 2.00GHz, 4 cœurs vus par Linux, 7,5 Go. Pas la VM arm64.
- Un seul conteneur par moteur, **mêmes limites** : `--cpus 2 --memory 1536m`, tas de 1 Go.
- Mode local pour les deux (pas de YARN dans le projet) : Hadoop 3.4.3 Streaming avec `LocalJobRunner`,
  Spark 4.1.4 avec `local[2]`. Les deux lisent le même HDFS (1 DataNode).
- Les autres services du projet tournaient pendant la mesure (Kafka, producteur, Elasticsearch…).
- Temps mesuré du lancement du conteneur à sa fin, démarrage de la JVM compris.
- Les `.gz` ne sont pas découpables : 2 fichiers = 2 tâches de lecture dans les deux cas.

## Temps d'exécution (secondes)

| Essai | MapReduce | Spark |
|---|---|---|
| 1 | 118,8 | 91,5 |
| 2 | 122,6 | 106,7 |
| 3 | 135,6 | 97,9 |
| **Médiane** | **122,6** | **97,9** |

## Lignes de code (hors lignes vides et commentaires, docstrings comprises)

| Version | Fichiers | Lignes |
|---|---|---|
| MapReduce | `mapper.py` (16) + `reducer.py` (10), plus la commande `hadoop jar` dans `lancer.sh` | 26 |
| Spark | `vues_spark.py` | 20 |

## Résultat (identique entre les deux moteurs aux 3 essais)

| Wiki | Vues |
|---|---|
| enwiki | 20 082 480 |
| dewiki | 3 403 769 |
| frwiki | 2 475 646 |
| eswiki | 1 825 691 |
| ptwiki | 598 002 |
| arwiki | 345 366 |
| wowiki | 235 |

## Lecture

- Spark est environ 20 % plus rapide (médianes). L'écart reste modeste : le travail est une seule
  agrégation, et le temps est surtout passé à décompresser et parcourir le texte, en Python pour
  MapReduce, dans la JVM pour Spark. C'est une explication probable, non mesurée séparément.
- Spark ne demande ni reducer ni gestion du tri : la logique tient dans une seule requête.
- Limites : 3 essais, petit volume, un seul nœud. Ces mesures ne disent rien du comportement sur
  un cluster ni sur les 21 jours.

## Reproduire

```bash
make up PROFILS=stockage,calcul      # HDFS démarré et date chargée ; l'image Spark construite
mapreduce/lancer.sh 2026-11-01 3
```
