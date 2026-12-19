# Matrices de décision pondérées (#9)

Choix de la base de restitution (NoSQL) et de l'outil de visualisation. Rédigé le 2026-12-19, révisé après relecture du sujet et de la fiche de cadrage.
Les notes sont des jugements argumentés, pas des mesures : chaque note indique si elle repose sur
l'implémentation du dépôt, sur la documentation officielle (sources en fin de document) ou sur une
estimation. Ce qui reste à mesurer ou à faire valider par l'équipe est listé au §5.

## 1. Contexte et contraintes

- **Ce que le sujet exige** (§4) : comparer au moins 3 options sur 5 critères pondérés, avec une note
  par critère et le total, pour la base de restitution et pour l'outil de visualisation. Un choix sans
  matrice, ou contredit par l'implémentation, perd les points de justification (rubrique R1, 10 points).
  Le sujet cite lui-même « Elasticsearch + Kibana » comme choix cohérent pour un thème centré
  recherche et séries temporelles, comme le nôtre (T3).

- **Profil léger** : 2 OCPU, 12 Go de RAM, images arm64, moins de 11 Go mesurés. Le sujet donne comme ordres de grandeur : environ 1,5 Go pour la base de
  restitution (tas JVM de 1 Go pour Cassandra ou Elasticsearch) et environ 0,5 Go pour l'outil de
  visualisation (Grafana ou Metabase de préférence). Budget de plafonds
  mémoire de 10,2 Go (`docs/retour-cadrage.md`, point 4). Elasticsearch a un plafond de 1,5 Go (tas JVM
  de 1 Go), Kibana de 1 Go (`infra/elastic/compose.yml`).
- **Ce que le tableau de bord doit calculer** : des comptages par fenêtre de temps et par wiki
  (indicateurs 1 et 2), un classement des pages les plus modifiées (3 et 5), des écarts à une
  référence historique (4 et 6), et trois indicateurs batch tirés de gold (7 : top 20 des articles,
  8 : répartition entre ordinateur, mobile web et application, 9 : carte de chaleur heure × jour de semaine).
- **Exigences de restitution** : une vue rafraîchie toutes les 30 s, réponses en moins de 1 s,
  compte correcteur en lecture seule, tableau de bord réimportable sur une machine vierge,
  uniquement des comptages affichés (aucun identifiant d'utilisateur).
- **Volumétrie** : 7 wikis suivis, quelques semaines de données, un seul nœud.

## 2. Méthode

- **Critères** (imposés par le sujet) : adéquation aux requêtes, latence, scalabilité, empreinte
  mémoire, maîtrise par l'équipe. Notes de 1 (très défavorable) à 5 (très favorable). Total =
  moyenne pondérée sur 5.
- **Poids** (identiques pour les deux matrices, choisis avant de noter) :
  - adéquation aux requêtes, 30 % : une base qui ne sait pas répondre aux questions du tableau de
    bord est éliminée, quelles que soient ses autres qualités ;
  - empreinte mémoire, 25 % : c'est la contrainte la plus dure du projet (12 Go pour Hadoop, Spark,
    Kafka, Elasticsearch, Kibana, Airflow et l'API) ;
  - latence, 20 % : critère d'acceptation de #24 (moins de 1 s) ;
  - maîtrise par l'équipe, 15 % : deux semaines de travail et une correction en lecture ; un outil
    inconnu coûte du temps de mise en route et des erreurs ;
  - scalabilité, 10 % seulement : la volumétrie est faible et le déploiement tient sur un nœud.
- **Règle de départage** : si l'écart entre les deux premiers est inférieur à 0,25 point, on garde
  l'option déjà déployée, sauf si l'autre résout un manque bloquant. Le gain attendu ne justifie
  pas alors le coût d'une migration.
- **Analyse de sensibilité** : on recalcule avec trois autres jeux de poids pour voir si le
  classement tient.

## 3. Restitution : Elasticsearch, MongoDB, Cassandra

| Critère | Poids | Elasticsearch | MongoDB | Cassandra |
|---|---:|---:|---:|---:|
| Adéquation aux requêtes | 30 % | 5 | 4 | 2 |
| Latence | 20 % | 4 | 4 | 3 |
| Scalabilité | 10 % | 4 | 4 | 5 |
| Empreinte mémoire | 25 % | 3 | 4 | 2 |
| Maîtrise par l'équipe | 15 % | 4 | 3 | 2 |
| **Total pondéré (sur 5)** | 100 % | **4,05** | **3,85** | **2,50** |

### Justification des notes

**Adéquation aux requêtes.**
- *Elasticsearch, 5* (implémentation) : les indicateurs 1 à 3 sont déjà écrits dans un index par jour
  avec un titre en `text` et en `keyword` (`serving/`, `spark/streaming/streaming_job.py`), et l'API
  (`api/main.py`) fait des agrégations par fenêtre, un classement des pages et une dernière valeur par
  wiki. Kibana lit Elasticsearch nativement.
- *MongoDB, 4* (estimation) : le pipeline d'agrégation sait faire fenêtres et classements, et un
  index texte est possible. Mais Kibana ne lit que Elasticsearch : choisir MongoDB imposerait aussi
  de changer d'outil de visualisation.
- *Cassandra, 2* (documentation) : le modèle est « une table par requête », sans agrégation ad hoc
  ni recherche plein texte native. Chaque question du tableau de bord demanderait une table
  dénormalisée et pré-agrégée par Spark.

**Théorème CAP et modèle d'accès** (demandés par le sujet). Notre déploiement tient sur un seul nœud :
il n'y a pas de partition réseau, donc le compromis CAP ne se joue pas en pratique ; il compte
si on passe à un cluster. Les écritures du streaming sont idempotentes (identifiant de document
déterministe, `_id` dans `streaming_job.py`) et le tableau de bord ne fait que lire : une cohérence
forte n'est pas nécessaire. Côté modèle d'accès : Elasticsearch rend un document cherchable
environ une seconde après l'écriture (intervalle de rafraîchissement par défaut), compatible avec une
vue rafraîchie toutes les 30 s ; MongoDB est de type CP par défaut (écriture sur un primaire) ;
Cassandra est de type AP avec cohérence réglable, mais son modèle impose de connaître les requêtes à
l'avance, partition par partition.

**Latence.** Les trois peuvent viser moins de 1 s. *Elasticsearch, 4* et *MongoDB, 4* (estimation) ;
*Cassandra, 3* : les lectures par clé sont rapides, mais les agrégations obligent à pré-calculer
ou à balayer des partitions. Aucun chronométrage n'a encore été fait sur la VM (§5).

**Scalabilité.** *Cassandra, 5* : conçue pour grandir par ajout de nœuds. *Elasticsearch, 4* (shards
et réplicas) et *MongoDB, 4* (sharding). Poids faible : un seul nœud suffit ici.

**Empreinte mémoire.**
- *Elasticsearch, 3* (implémentation) : plafond de 1,5 Go dans `infra/elastic/compose.yml`, soit
  environ 15 % des 10,2 Go de plafonds du projet. C'est le plus gros poste après Spark.
- *MongoDB, 4* (documentation, non mesuré) : le cache WiredTiger vaut par défaut le plus grand de
  50 % de (RAM − 1 Go) et de 256 Mo ; il se règle à la baisse, mais en conteneur il faut le fixer
  explicitement.
- *Cassandra, 2* (sujet et documentation) : le sujet admet un tas de 1 Go pour Cassandra, soit le
  même budget que Elasticsearch (environ 1,5 Go). Mais la documentation de Cassandra recommande un
  tas d'au moins 2 Go et un serveur de production d'au moins 8 Go de RAM : à 1 Go, le risque de
  pauses de ramasse-miettes ou de manque de mémoire augmente.

**Maîtrise par l'équipe.** *Elasticsearch, 4* : modèles d'index (#24), écriture depuis le streaming
(#71) et API (#29) sont déjà faits et testés par l'équipe. *MongoDB, 3* et *Cassandra, 2* : aucun
usage dans le projet, connaissances de cours seulement (à confirmer par l'équipe, §5).

### Résultat et décision

Elasticsearch arrive en tête (4,05) devant MongoDB (3,85), très loin devant Cassandra (2,50).
L'écart avec MongoDB est inférieur à 0,25 : on applique la règle de départage, et Elasticsearch
l'emporte aussi parce qu'il est déjà déployé et qu'il est le seul à brancher Kibana sans couche
intermédiaire.

**Sensibilité** :

| Scénario | Elasticsearch | MongoDB | Cassandra | Premier |
|---|---:|---:|---:|---|
| Poids de base (30 / 20 / 10 / 25 / 15) | 4,05 | 3,85 | 2,50 | Égalité pratique : Elasticsearch / MongoDB |
| Mémoire prioritaire (20 / 15 / 5 / 40 / 20) | 3,80 | 3,80 | 2,30 | Égalité pratique : Elasticsearch / MongoDB |
| Requêtes prioritaires (45 / 20 / 5 / 15 / 15) | 4,30 | 3,85 | 2,35 | Elasticsearch |
| Poids égaux (20 / 20 / 20 / 20 / 20) | 4,00 | 3,80 | 2,80 | Égalité pratique : Elasticsearch / MongoDB |

Elasticsearch reste premier ou à égalité dans tous les scénarios. Quand la mémoire pèse 40 %, il est
à égalité avec MongoDB (3,80 chacun) : c'est le point à surveiller.

### Alternatives écartées

- **Cassandra** : écartée d'abord sur le modèle de requêtes, trop rigide pour des agrégations de
  tableau de bord (une table par requête, pas de recherche texte native). Sur la mémoire, le
  sujet admet un tas de 1 Go, mais c'est la moitié du minimum recommandé par sa documentation.
- **MongoDB** : sérieuse alternative sur la mémoire, écartée parce qu'elle obligerait à renoncer à
  Kibana et à réécrire le chargement (#24, #71) et l'API (#29) sans gain démontré. Son exigence de
  microarchitecture ARMv8.2-A au minimum sur arm64 est à vérifier sur la VM Oracle avant tout essai.

## 4. Visualisation : Kibana, Grafana, Superset

| Critère | Poids | Kibana | Grafana | Superset |
|---|---:|---:|---:|---:|
| Adéquation aux requêtes | 30 % | 5 | 4 | 2 |
| Latence | 20 % | 4 | 4 | 3 |
| Scalabilité | 10 % | 3 | 4 | 4 |
| Empreinte mémoire | 25 % | 2 | 4 | 1 |
| Maîtrise par l'équipe | 15 % | 4 | 2 | 2 |
| **Total pondéré (sur 5)** | 100 % | **3,70** | **3,70** | **2,15** |

### Justification des notes

**Adéquation aux requêtes.**
- *Kibana, 5* (implémentation) : même version que Elasticsearch, vues groupées par question métier,
  rafraîchissement automatique à 30 s, rôle en lecture seule pour le correcteur et export des objets
  en `ndjson`, comme le demande #28.
- *Grafana, 4* (documentation) : source Elasticsearch intégrée (versions 7.17, 8.x et 9.x
  supportées), très bon sur les séries temporelles, rafraîchissement automatique et rôle de simple
  lecteur. Un peu moins à l'aise que Kibana pour parcourir des champs texte.
- *Superset, 2* (documentation) : l'accès à Elasticsearch passe par un pilote SQL en lecture
  seule (`elasticsearch-dbapi`), dont le dépôt ne mentionne que la version 7 d'Elasticsearch, alors
  que nous sommes en 8. La traduction SQL limite les agrégations disponibles.

**Latence.** *Kibana, 4* et *Grafana, 4* interrogent Elasticsearch avec ses agrégations natives.
*Superset, 3* ajoute une traduction SQL. Rien n'est chronométré encore (§5).

**Scalabilité.** *Superset, 4* (plusieurs processus de travail possibles) et *Grafana, 4* ;
*Kibana, 3* : une instance qui garde son état dans Elasticsearch. Poids faible : un correcteur et
quelques lecteurs.

**Empreinte mémoire.**
- *Kibana, 2* (implémentation) : plafond de 1 Go, porté de 0,5 à 1 Go après le retour de
  l'enseignante parce qu'il dépasse souvent 0,5 Go.
- *Grafana, 4* (estimation, non mesuré) : un seul service sans base à part pour un usage simple.
- *Superset, 1* (estimation d'après l'architecture, non mesuré) : serveur web plus base de
  métadonnées, et un cache pour un usage en production.

**Maîtrise par l'équipe.** *Kibana, 4* : déjà déployé (#54), avec ses modèles d'index (#67) et les
tableaux de bord en cours (#28). *Grafana, 2* et *Superset, 2* : jamais installés dans le projet,
image, source de données et import des tableaux de bord à construire.

### Critères demandés par le sujet pour la visualisation

| Outil | Rafraîchissement | Droits d'accès | Coût d'hébergement |
|---|---|---|---|
| Kibana | automatique, 30 s retenu (exigence : 60 s au plus) | rôles ; compte correcteur en lecture seule | libre ; plafond de 1 Go, validé après le retour de l'enseignante |
| Grafana | rafraîchissement automatique du tableau de bord | rôle de simple lecteur | libre ; environ 0,5 Go selon le sujet, qui le recommande pour le profil léger |
| Superset | rafraîchissement automatique possible (à vérifier) | rôles intégrés | libre ; plusieurs composants à héberger |

### Résultat et décision

Kibana et Grafana sont à égalité à 3,70 ; Superset est loin derrière (2,15). Kibana est retenu par
la règle de départage : il est déjà déployé et configuré, et passer à Grafana coûterait une nouvelle
image, une nouvelle source de données et la reconstruction de tous les tableaux de bord pour un gain
de mémoire non mesuré.

**Sensibilité** :

| Scénario | Kibana | Grafana | Superset | Premier |
|---|---:|---:|---:|---|
| Poids de base (30 / 20 / 10 / 25 / 15) | 3,70 | 3,70 | 2,15 | Égalité pratique : Kibana / Grafana |
| Mémoire prioritaire (20 / 15 / 5 / 40 / 20) | 3,35 | 3,60 | 1,85 | Grafana |
| Requêtes prioritaires (45 / 20 / 5 / 15 / 15) | 4,10 | 3,70 | 2,15 | Kibana |
| Poids égaux (20 / 20 / 20 / 20 / 20) | 3,60 | 3,60 | 2,40 | Égalité pratique : Kibana / Grafana |

Le classement **bascule vers Grafana** quand la mémoire pèse 40 % : c'est le point faible de Kibana
(plafond de 1 Go). **Plan B** : si `docker stats` sur la VM montre que le budget mémoire ne tient pas
(plus de 11 Go), remplacer Kibana par Grafana libérerait de la mémoire ; Grafana lit déjà les index
actuels sans changement côté Elasticsearch.

### Alternatives écartées

- **Superset** : écarté sur l'adéquation (pilote SQL en lecture seule, version 8 d'Elasticsearch non
  annoncée comme supportée) et sur la mémoire (plus de composants à héberger).
- **Grafana** : à égalité de points, écarté par coût de migration ; il reste le plan B mémoire. Le
  sujet le recommande pour le profil léger (environ 0,5 Go contre 1 Go pour Kibana).
- **Metabase** : cité par le sujet mais non noté, la fiche de cadrage comparant trois outils. Aucun
  pilote Elasticsearch officiel n'a été trouvé dans la documentation consultée (à vérifier avant de
  l'écrire dans le rapport).

## 5. Ce qui reste à mesurer ou à valider avant le rendu

- [ ] `docker stats` d'Elasticsearch et de Kibana en charge sur la VM : remplacer les plafonds par des
      consommations mesurées (c'est ce qui décide du plan B).
- [ ] Temps de réponse des requêtes du tableau de bord (critère de #24 : moins de 1 s) sur la VM.
- [ ] **Notes de maîtrise de l'équipe** : chacun confirme ou corrige (Elasticsearch 4, MongoDB 3,
      Cassandra 2, Kibana 4, Grafana 2, Superset 2). Ce sont les seules notes qui ne se vérifient
      pas dans le dépôt.
- [ ] Les notes marquées « estimation » (MongoDB, Grafana, Superset) : à confirmer par un essai
      ou à garder explicitement comme estimations dans le rapport.
- [ ] Vérifier le support de la version 8 d'Elasticsearch par `elasticsearch-dbapi` avant de
      maintenir la note de Superset.
- [ ] Vérifier qu'aucun pilote Elasticsearch officiel n'existe pour Metabase avant de l'écarter dans
      le rapport.
- [ ] Reprendre ce document dans le chapitre 4 du rapport (3 pages) : tableaux, résultat, alternatives.
- [ ] Relecture par au moins un autre membre (critère d'acceptation de #9).

## 6. Cohérence avec l'implémentation

| Décision | Où dans le dépôt |
|---|---|
| Elasticsearch 8, index par jour, titre `text` + `keyword` | `serving/`, `infra/elastic/compose.yml` |
| Écriture des indicateurs temps réel dans Elasticsearch | `spark/streaming/streaming_job.py` (#22, #71) |
| API de lecture des indicateurs | `api/main.py` (#29) |
| Kibana, plafond 1 Go, vue à 30 s, export `ndjson` | `infra/elastic/compose.yml`, `dashboard/` (#28) |

## Sources

- Cassandra, choix du matériel (tas d'au moins 2 Go, production minimale à 8 Go de RAM) :
  https://cassandra.apache.org/doc/4.0/cassandra/operating/hardware.html
- MongoDB, cache WiredTiger par défaut : https://www.mongodb.com/docs/v8.2/faq/storage/ ;
  exigence ARMv8.2-A sur arm64 : https://www.mongodb.com/docs/v8.3/administration/production-notes/
- Grafana, source de données Elasticsearch (versions supportées) :
  https://grafana.com/docs/grafana/latest/datasources/elasticsearch/
- Metabase, pilotes officiels : https://www.metabase.com/docs/latest/databases/connecting
- Superset, accès à Elasticsearch : https://superset.apache.org/user-docs/databases/supported/elasticsearch ;
  pilote : https://github.com/preset-io/elasticsearch-dbapi ;
  images (multi-plateformes arm64 et amd64) : https://superset.apache.org/user-docs/6.0.0/installation/docker-builds
