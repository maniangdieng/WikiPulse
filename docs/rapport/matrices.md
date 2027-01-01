# Matrices de décision pondérées

Ce document justifie deux choix imposés par le sujet (§4) : la **base de restitution** et l'**outil de
visualisation**. Pour chacun, trois options sont comparées sur les cinq critères du sujet, avec un poids,
une note de 1 (défavorable) à 5 (favorable) et le total pondéré.

> **Statut.** Proposition de rédaction, à relire et à ajuster par toute l'équipe (issue #9). Seules les
> options retenues (Elasticsearch, Kibana) ont été déployées et mesurées. Les notes des autres options
> s'appuient sur leur documentation et sur les estimations du sujet : elles sont marquées « estimé ».

## 1. Les critères et leurs poids

| Critère | Ce qu'il mesure dans ce projet |
|---|---|
| Adéquation aux requêtes | Le tableau de bord pose neuf requêtes (fiche de cadrage) : agrégations par fenêtre de temps, top N par page, recherche par titre, répartition, carte de chaleur. |
| Latence | Résultat en moins d'une seconde (critère de #24) et vue rafraîchie en 60 s au plus (sujet, étape 8). |
| Scalabilité | Comportement à dix fois le volume (chapitre 11 du rapport), même si le déploiement tient sur un seul nœud. |
| Empreinte mémoire | Budget de 11 Go pour toute la plateforme ; 2,5 Go réservés à la restitution et à la visualisation (`infra/README.md`). |
| Maîtrise par l'équipe | Déjà déployé, testé et relu par des membres du groupe ; ateliers du cours. |

| Critère | Poids restitution | Poids visualisation | Justification |
|---|---|---|---|
| Adéquation aux requêtes | 30 % | 35 % | C'est ce qui décide de la forme du modèle de données (étape 6) et de ce que l'on peut afficher (étape 8). |
| Latence | 20 % | 15 % | Exigence chiffrée du sujet. Elle pèse plus sur la base (moteur de requêtes) que sur l'outil. |
| Scalabilité | 10 % | 5 % | Un seul nœud est déployé (profil léger) : le critère compte surtout pour le bilan critique. |
| Empreinte mémoire | 25 % | 20 % | Contrainte dure : Elasticsearch est déjà à 87-89 % de son plafond de 1,5 Go sans données. |
| Maîtrise par l'équipe | 15 % | 25 % | Une interface se construit à la main : le temps d'apprentissage compte davantage que pour une base. |

Chaque colonne de poids totalise 100 %.

### Comment la note « maîtrise par l'équipe » est fixée

La note ne vient pas d'un vote : elle suit une règle unique, appliquée à toute l'équipe.

| Note | Règle |
|---|---|
| 4 | Outil déployé, testé et relu dans le projet par plusieurs membres |
| 3 | Outil vu en cours ou en atelier, pas encore utilisé dans le projet |
| 2 | Outil jamais pratiqué par l'équipe |

Aucun outil n'a 5 : personne ne l'a utilisé en production avant ce projet.

| Outil | Elasticsearch | Cassandra | MongoDB | Kibana | Grafana | Superset |
|---|---|---|---|---|---|---|
| Maîtrise | 4 | 3 | 3 | 4 | 3 | 3 |

Des notes individuelles ont été proposées en revue (par exemple Grafana 4). Nous gardons la règle
ci-dessus parce qu'elle s'appuie sur ce qui a été fait dans le dépôt (issues #7, #24 ; PR #54, #67) et non
sur une impression.

## 2. Base de restitution : Elasticsearch, Cassandra ou MongoDB

| Critère (poids) | Elasticsearch | Cassandra | MongoDB |
|---|---|---|---|
| Adéquation aux requêtes (30 %) | **5** | 3 | 3 |
| Latence (20 %) | **4** | 5 | 4 |
| Scalabilité (10 %) | **4** | 5 | 4 |
| Empreinte mémoire (25 %) | **2** | 2 | 3 |
| Maîtrise par l'équipe (15 %) | **4** | 3 | 3 |
| **Total (sur 5)** | **3,80** | **3,35** | **3,30** |

Points pondérés (poids × note) : Elasticsearch 1,50 + 0,80 + 0,40 + 0,50 + 0,60 ; Cassandra 0,90 + 1,00 +
0,50 + 0,50 + 0,45 ; MongoDB 0,90 + 0,80 + 0,40 + 0,75 + 0,45.

**Choix retenu : Elasticsearch (3,80).**

### Justification des notes

- **Adéquation.** Elasticsearch fait nativement les agrégations sur séries temporelles (somme par fenêtre,
  top N avec `terms`, histogrammes) et la recherche dans le titre d'un article (champ `text` avec un
  sous-champ `keyword`). Cassandra impose de connaître les requêtes à l'avance : une table par requête,
  des agrégations ad hoc limitées et une recherche par titre peu naturelle. MongoDB sait agréger
  (pipeline d'agrégation, index de texte) mais n'offre pas de lien direct avec les outils de tableau de
  bord retenus. *(estimé pour Cassandra et MongoDB)*
- **Latence.** Un document devient lisible environ une seconde après son écriture (intervalle de
  rafraîchissement par défaut), ce qui convient à des indicateurs calculés toutes les 30 s. Cassandra
  répond très vite à une lecture par clé de partition, d'où sa meilleure note. *(estimé pour Cassandra
  et MongoDB)*
- **Scalabilité.** Les trois se répartissent sur plusieurs nœuds ; Cassandra est conçue pour des
  écritures massives sans coordinateur unique.
- **Mémoire.** Mesure sur le déploiement (`docker stats`, sans données) : Elasticsearch 1,30 à 1,34 Gio
  pour un plafond de 1,5 Gio, dont un tas Java de 1 Go. Le sujet indique le même ordre de grandeur pour
  Cassandra (tas Java limité à 1 Go). MongoDB est un processus natif dont le cache se plafonne par
  configuration : note légèrement supérieure. *(estimé pour Cassandra et MongoDB)*
- **Maîtrise.** Elasticsearch est déjà déployé, sécurisé, testé et relu par plusieurs membres (issue #7 et PR #54,
  issue #24 et PR #67). Les deux autres n'ont pas été pratiquées dans le projet.

### Modèle d'accès et théorème CAP

Les requêtes du tableau de bord sont des **lectures analytiques** sur de petits volumes d'indicateurs déjà
calculés (quelques centaines de documents par jour pour le batch ; davantage pour le flux).
Le modèle d'Elasticsearch (index par jour et par famille, alias de lecture) suit directement ces requêtes
(`docs/conventions.md` §8).

Selon la classification usuelle, Cassandra privilégie la disponibilité et la tolérance au partitionnement
(AP, cohérence réglable) ; MongoDB la cohérence et la tolérance au partitionnement (CP, un seul primaire
par jeu de réplicas) ; Elasticsearch se situe entre les deux selon la configuration. Dans notre
déploiement à un seul nœud sans réplica, ces compromis ne s'exercent pas : le choix repose donc sur le
modèle d'accès et sur la mémoire, pas sur le théorème CAP.

### Alternatives écartées

- **Cassandra** : excellente pour des écritures massives indexées par zone et par heure (le sujet cite ce
  cas pour le thème sur les courses de taxis), mais notre tableau de bord a besoin d'agrégations libres et
  de recherche par titre, que son modèle rend coûteuses. Même empreinte mémoire qu'Elasticsearch.
- **MongoDB** : adaptée à des documents hétérogènes (le sujet cite le thème commerce). Nos documents ont
  un schéma fixe, et il n'y a pas d'intégration native avec l'outil de visualisation retenu.

## 3. Outil de visualisation : Kibana, Grafana ou Superset

| Critère (poids) | Kibana | Grafana | Superset |
|---|---|---|---|
| Adéquation aux requêtes (35 %) | **5** | 4 | 3 |
| Latence / rafraîchissement (15 %) | **4** | 5 | 3 |
| Scalabilité (5 %) | **3** | 4 | 4 |
| Empreinte mémoire (20 %) | **3** | 4 | 2 |
| Maîtrise par l'équipe (25 %) | **4** | 3 | 3 |
| **Total (sur 5)** | **4,10** | **3,90** | **2,85** |

Points pondérés : Kibana 1,75 + 0,60 + 0,15 + 0,60 + 1,00 ; Grafana 1,40 + 0,75 + 0,20 + 0,80 + 0,75 ;
Superset 1,05 + 0,45 + 0,20 + 0,40 + 0,75.

**Choix retenu : Kibana (4,10).** L'écart avec Grafana est faible : voir l'analyse de sensibilité.

### Justification des notes

- **Adéquation.** Kibana lit les index Elasticsearch avec leur mapping (champs `date`, `keyword`, `text`) et
  propose les agrégations nécessaires (top N, histogramme, carte de chaleur). Grafana possède aussi une
  source de données Elasticsearch native, avec moins de fonctions de recherche dans les titres. Superset
  passe par une couche SQL vers Elasticsearch, moins directe. *(estimé pour Grafana et Superset)*
- **Rafraîchissement.** Kibana : actualisation automatique configurable (30 s retenue, pour une exigence
  de 60 s). Grafana : intervalle minimal par défaut de 5 s. Superset : actualisation possible, mais les
  requêtes passent par un cache.
- **Mémoire.** Mesure : Kibana 762 à 812 Mio pour un plafond de 1 Gio (`docker stats`, deux machines). Le sujet estime
  Grafana à environ 0,5 Go. Superset demande une application et une base de métadonnées : plus lourd.
  *(estimé pour Grafana et Superset)*
- **Scalabilité.** Il s'agit du nombre de lecteurs simultanés et du nombre de tableaux de bord. Kibana
  garde son état dans Elasticsearch et peut tourner en plusieurs instances, mais chaque instance consomme
  beaucoup de mémoire (762 à 812 Mio mesurés pour un plafond de 1 Gio) : monter en charge coûte cher en
  mémoire, d'où la note 3. Grafana est plus léger par instance et délègue les requêtes à la source de
  données : note 4. Superset a été conçu pour passer à l'échelle (processus web, exécuteurs asynchrones,
  cache de requêtes) au prix de plus de composants à déployer : note 4. *(estimé pour Grafana et Superset)*
- **Maîtrise.** Kibana est déployé et testé par plusieurs membres du groupe ; Grafana et Superset ne l'ont
  pas été dans le projet.

### Droits d'accès, rafraîchissement et coût

- **Accès.** Kibana s'appuie sur la sécurité d'Elasticsearch, déjà activée : un rôle en lecture seule pour
  le compte `correcteur` se crée sans composant supplémentaire (issue #28). Grafana (rôle *Viewer*) et
  Superset (rôles) proposent un mécanisme équivalent, mais avec leur propre base d'utilisateurs.
- **Livrable.** Le sujet demande un export du tableau de bord dans `dashboard/` : Kibana exporte et
  réimporte ses objets enregistrés au format `ndjson`.
- **Coût d'hébergement.** Les trois sont gratuits. Le coût réel est la mémoire (section ci-dessus) : la
  VM Oracle Always Free dispose de 12 Go au total.
- **Licences.** À relever dans l'annexe D du rapport (Elasticsearch et Kibana proposent la licence AGPLv3
  en plus de la licence Elastic depuis la version 8.16 : à vérifier sur le site de l'éditeur).

## 4. Analyse de sensibilité

Les poids sont un choix de l'équipe. Voici ce qui change si l'on pèse davantage la mémoire.

| Hypothèse | Elasticsearch | Cassandra | MongoDB |
|---|---|---|---|
| Poids de départ (30/20/10/25/15) | **3,80** | 3,35 | 3,30 |
| Mémoire à 40 % (25/15/5/40/15) | **3,45** | 3,00 | 3,20 |
| Adéquation à 20 % (20/20/10/25/25) | **3,70** | 3,35 | 3,30 |

| Hypothèse | Kibana | Grafana | Superset |
|---|---|---|---|
| Poids de départ (35/15/5/20/25) | **4,10** | 3,90 | 2,85 |
| Mémoire à 30 % (30/15/5/30/20) | 3,95 | 3,95 | 2,75 |
| Mémoire à 40 % (25/10/5/40/20) | 3,80 | 3,90 | 2,65 |

- **Restitution** : Elasticsearch reste premier dans toutes les hypothèses testées.
- **Visualisation** : le choix de Kibana tient avec les poids de départ, il y a égalité quand la mémoire
  pèse 30 %, et Grafana passe devant au-delà. Grafana est donc une alternative crédible si la mémoire
  devenait le facteur décisif. Nous gardons Kibana pour son adéquation à Elasticsearch, la sécurité unifiée
  et l'export `ndjson` ; la mesure du tableau de bord réel (issue #28) confirmera ou non l'empreinte.

## 5. Cohérence avec l'implémentation

| Décision | Où le vérifier |
|---|---|
| Elasticsearch 8.19.26, sécurité activée, tas de 1 Go, plafond de 1,5 Go | `infra/elastic/compose.yml` |
| Index par famille, alias de lecture, `dynamic: strict` | `serving/templates/*.json` |
| Kibana 8.19.26, plafond de 1 Go | `infra/elastic/compose.yml` |
| Rafraîchissement de 30 s | prévu dans le tableau de bord (issue #28), export attendu dans `dashboard/` |

Limites à garder en tête : un seul nœud (aucune démonstration de scalabilité ni de CAP), et mesures de
mémoire faites sans données : elles seront refaites pendant l'écriture des indicateurs (#22, #24) et avec
le tableau de bord réel (#28). Elasticsearch ayant peu de marge, le repli prévu est un tas de 768 Mo.
