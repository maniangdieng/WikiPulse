# Conventions et contrats d'interface

Ce document fixe **les noms et les formats partagés** entre les modules : ce qu'un membre produit
et ce qu'un autre consomme. Les mêmes valeurs sont définies en Python dans
[`common/config.py`](../common/config.py) : **importez-les, ne les recopiez pas**.

Toute modification de ce document passe par une PR relue par les membres concernés.

## 0. Deux jeux de noms : nos postes et le serveur partagé DataPulse

L'enseignante met à disposition un serveur partagé par les six groupes (`https://10.158.31.80/`,
conventions du 8 décembre 2026, #101). Chaque groupe y a son espace `g3` et les noms y sont imposés.
La variable **`GROUPE`** choisit le jeu de noms (`common/config.py`, #95) :

| Ressource | Sans `GROUPE` (postes, CI, Docker Compose) | `GROUPE=g3` (serveur DataPulse) | Variable du serveur acceptée |
|---|---|---|---|
| Lac HDFS | `/datalake/…` | `/datalake/g3/…` | `DATALAKE_DIR` |
| Checkpoints | `/checkpoints/<job>` | `/datalake/g3/_checkpoints/<job>` | `CHECKPOINT_DIR` |
| Tables Iceberg | `lake.silver.pageviews` | `lake.g3_silver.pageviews` | `ICEBERG_NAMESPACE_PREFIX` |
| Topic Kafka | `wiki.recentchange` | `g3.events` | `KAFKA_TOPIC` |
| Index Elasticsearch | `wikipulse-<famille>-AAAA.MM.JJ`, alias `wikipulse-<famille>` | `g3-<famille>-…`, alias `g3-<famille>` | `ES_INDEX_PREFIX` |
| Compte Elasticsearch | `elastic` / `ELASTIC_PASSWORD` | `g3` / `ES_PASSWORD` | `ES_USERNAME`, `ES_PASSWORD` |
| Sel de pseudonymisation | `PSEUDO_SALT` | `HASH_SALT` | `HASH_SALT` |
| Spark | master et catalogue `lake` définis par `common/spark.py` | fournis par le serveur, jamais redéfinis | — |

- Toujours passer par `cfg.table(zone, nom)`, `cfg.espace(zone)`, `cfg.alias_es(famille)`,
  `cfg.identifiants_es()` et `TOPIC_RECENTCHANGE` : aucun nom en dur dans le code.
- Les scripts de `sql/` restent écrits avec `lake.<zone>` ; `spark-submit common/sql.py sql/<script>.sql`
  les exécute dans l'espace du groupe.
- **Les tâches Airflow du serveur ne reçoivent pas les variables du groupe** : le DAG passe `GROUPE=g3`
  à chaque job (#97), ce qui suffit pour tous les noms ci-dessus.
- Sur le serveur, n'écrire que dans notre espace (`/datalake/g3`, `lake.g3_*`, `g3.*`, `g3-*`).

Les sections 1 à 8 décrivent les noms locaux ; sur le serveur, appliquer le tableau ci-dessus.

### Réglages et secrets dans les DAG Airflow (fiche DataPulse mise à jour, §4)

Les réglages et secrets du groupe sont copiés dans Airflow par l'enseignante, sous des noms préfixés
`g3_` : une **variable Airflow** par réglage et une **connexion** `g3_elasticsearch`. Les jobs n'en savent
rien : le DAG les recopie dans les variables d'environnement que `common/config.py` lit déjà.

| Variable d'environnement du job | Valeur passée par le DAG |
|---|---|
| `GROUPE` | `"g3"` |
| `HASH_SALT` (sel de pseudonymisation, `silver_recentchange`) | `"{{ var.value.g3_hash_salt }}"` |
| `KAFKA_TOPIC` | `"{{ var.value.g3_kafka_topic }}"` |
| `ES_PASSWORD` (index Elasticsearch, fraîcheur du streaming) | `"{{ var.value.g3_es_password }}"` |

```python
SparkSubmitOperator(..., pool="spark", env_vars={"GROUPE": "g3", "HASH_SALT": "{{ var.value.g3_hash_salt }}"})
BashOperator(..., env={"GROUPE": "g3", "ES_PASSWORD": "{{ var.value.g3_es_password }}"}, append_env=True)
```

Dans du code Python de DAG, **sur le serveur seulement (Airflow 3.4)** : `from airflow.sdk import Variable` puis
`Variable.get("g3_hash_salt")`, ou `from airflow.hooks.base import BaseHook` puis
`BaseHook.get_connection("g3_elasticsearch")` (`host`, `port`, `login`, `password`). `airflow.sdk` n'existe pas
dans notre Airflow local (2.10.4), où l'import est `from airflow.models import Variable`. Les gabarits
`{{ var.value.… }}` marchent dans les deux versions.

- **Ne lire que les noms qui commencent par `g3_`** : lire ceux d'un autre groupe est une fraude, visible
  dans le dépôt. `tests/test_dags_reglages_groupe.py` refuse tout autre nom dans `airflow/dags/`.
- **Ne jamais afficher un secret** (`print`, journal) : le même test refuse un `print` ou un appel de
  journal (`log.info`, `logging.warning`…) qui reçoit une valeur lue dans Airflow, directement ou par une
  variable Python qui la contient. Il ne suit pas une valeur passée d'une fonction à une autre : la relecture
  reste nécessaire.
- **Le sel peut s'afficher en clair dans l'interface Airflow.** Airflow ne masque une valeur que si le nom
  de la variable contient un mot comme `password`, `secret` ou `token` (réglage `sensitive_var_conn_names`).
  `g3_es_password` est donc masqué, mais pas `g3_hash_salt` : le sel passé par `env_vars` serait lisible
  dans l'onglet « Rendered Template » d'une tâche, sur un Airflow partagé par six groupes. À vérifier sur
  le serveur avec un premier run ; s'il apparaît, demander à l'enseignante d'ajouter `salt` à
  `sensitive_var_conn_names` ou de renommer la variable (question posée dans #101).
- Les noms autres que ceux de la fiche (`g3_kafka_topic`, `g3_hash_salt`, `g3_es_password`) sont à vérifier
  dans l'interface Airflow (Admin › Variables) avant de les utiliser. Une clé supplémentaire se demande à
  l'enseignante.

## 1. Temps

- Tous les horodatages sont en **UTC** (conteneurs avec `TZ=UTC`, Spark avec
  `spark.sql.session.timeZone=UTC`).
- Les dates de partition s'écrivent `AAAA-MM-JJ` (ex. `date=2026-11-03`), les heures `HH` sur deux chiffres.

## 2. Services et adresses internes

Noms d'hôtes sur le réseau Docker `wikipulse_default` (= nom du service Compose).

| Service | Hôte:port interne | Port local (127.0.0.1) | Rôle |
|---|---|---|---|
| `namenode` | `namenode:8020` (RPC), `:9870` (web) | 9870 | HDFS |
| `datanode` | `datanode:9864` | – | HDFS |
| `iceberg-rest` | `http://iceberg-rest:8181` | 8181 | Catalogue Iceberg |
| `kafka` | `kafka:9092` | – | Broker (listener interne) |
| `kafdrop` | `kafdrop:9000` | 9000 | Interface Kafka |
| `producer` | – | – | Collecteur / producteur EventStreams |
| `spark-master` | `spark://spark-master:7077`, `:8080` (web) | 8080 | Spark |
| `spark-worker` | `:8081` (web) | 8081 | Spark |
| `airflow-webserver` | `:8080` | 8085 | Airflow |
| `postgres` | `postgres:5432` | – | Base d'Airflow |
| `elasticsearch` | `http://elasticsearch:9200` | 9200 | Restitution |
| `kibana` | `:5601` | 5601 | Tableau de bord |
| `api` | `:8000` | 8000 | API FastAPI |
| `caddy` | – | 80, 443 (publics, en production) | Reverse proxy |

## 3. HDFS

```
/datalake/bronze/pageviews/date=AAAA-MM-JJ/pageviews-AAAAMMJJ-HH0000.gz   fichiers bruts (#11)
/datalake/bronze/recentchange/date=AAAA-MM-JJ/heure=HH.jsonl.gz           flux brut (#42, #13)
/datalake/warehouse/                                                        entrepôt Iceberg (#5)
/checkpoints/<nom-du-job>/                                                  checkpoints streaming
```

- Pageviews : l'heure du nom de fichier (UTC) est la **fin** de la période. Le dossier `date=J`
  contient les 24 fichiers qui couvrent le jour J : `pageviews-J-010000.gz` à `J-230000.gz`,
  plus `pageviews-(J+1)-000000.gz`.
- Facteur de réplication : 1 (profil léger, un seul DataNode). Taille de bloc : 128 Mo.
- **Utilisateur HDFS** : tous les jobs (Spark, Airflow, producteur) écrivent en tant que
  `wikipulse`, via la variable `HADOOP_USER_NAME` de `.env` (chargée par `env_file`). Les zones
  appartiennent à cet utilisateur et sont créées par le service éphémère `hdfs-init`
  (`infra/hadoop/demarrer.sh`) : un job n'a pas à les créer. `/datalake/bronze/recentchange` est en `700`.
- **Dépendre de HDFS** : un service qui lit ou écrit dans le lac déclare
  `depends_on: { hdfs-init: { condition: service_completed_successfully } }`, et non
  `namenode: service_healthy` (le NameNode est actif avant que les zones existent).
- Sans Kerberos, ces permissions protègent contre les erreurs, pas contre un utilisateur
  malveillant (`HADOOP_USER_NAME` se déclare librement) : la vraie barrière est qu'aucun port
  HDFS n'est exposé hors du réseau Docker.
- `/datalake/bronze/recentchange` contient des **pseudonymes en clair** : accès restreint,
  rétention 30 jours, jamais lu par un service exposé.

## 4. Kafka

| Élément | Valeur |
|---|---|
| Topic | `wiki.recentchange` |
| Partitions / réplication | 3 / 1 |
| Rétention | 24 h |
| Clé | `wiki:title` (ex. `frwiki:Dakar`), encodée en UTF-8 |
| Valeur | JSON UTF-8, une ligne par événement |

**Choix de la clé de partition.** La clé `wiki:title` vise à mieux répartir les événements
entre les trois partitions tout en regroupant les modifications d'une même page dans
la même partition. L'ordre global par wiki n'est pas nécessaire, car les indicateurs
streaming utilisent des fenêtres sur `event_time` avec watermark (#13).

**Format de la valeur.** C'est l'événement EventStreams `recentchange` d'origine, **pseudonymisé
par le producteur** (retour de l'enseignante, voir `docs/retour-cadrage.md`) :

- le champ `user` est **supprimé** et remplacé par `user_hash` (voir §6) ;
- les champs de texte libre qui peuvent contenir des noms d'utilisateurs ou des IP
  (`comment`, `parsedcomment`, `log_params`, `log_action_comment`) sont **supprimés** ;
- tous les autres champs restent inchangés (`meta.id`, `meta.dt`, `wiki`, `type`, `title`,
  `namespace`, `bot`, `timestamp`, `length`, `revision`, `server_name`…).

> À confirmer dans #13 : la liste des champs supprimés, après examen d'un échantillon réel du flux.

## 5. Tables Iceberg

Catalogue Spark : **`lake`** (type REST). Espaces de noms : `bronze`, `silver`, `gold`, `quarantine`.

| Table | Contenu | Issue | Responsable |
|---|---|---|---|
| `lake.bronze.pageviews` | `ligne` brute, `ts` (début de l'heure couverte) | #12 | @Yahyadrame |
| `lake.bronze.recentchange` | `json` brut (pseudonymes en clair), `ts` (début de l'heure couverte) | #12 | @Yahyadrame |
| `lake.silver.pageviews` | consultations typées (`ts`, `wiki`, `acces`, `page_title`, `count_views`, `total_response_size`), 7 wikis suivis | #15 | @Yahyadrame |
| `lake.silver.recentchange` | événements nettoyés et pseudonymisés | #16, #14 | @Yahyadrame, @MameDiarra-D |
| `lake.quarantine.pageviews` | rejets + `motif_rejet` | #15 | @Yahyadrame |
| `lake.quarantine.recentchange` | rejets + `motif_rejet` | #16 | @Yahyadrame |
| `lake.gold.fait_consultation` | table de faits | #17 | @Yahyadrame |
| `lake.gold.dim_temps`, `dim_wiki`, `dim_page`, `dim_acces` | dimensions | #17 | @Yahyadrame |
| `lake.gold.indicateurs_temps_reel` | agrégats fenêtrés du streaming | #22, #23 | @MameDiarra-D |

Sur le serveur DataPulse (`GROUPE=g3`), le groupe n'a pas d'espace de quarantaine : les rejets vont
dans `lake.g3_silver.pageviews_quarantaine` et `lake.g3_silver.recentchange_quarantaine` (#100).

Le schéma de colonnes de chaque table est défini dans `sql/` par son responsable, puis reporté ici.

Schéma en étoile gold : voir [`schema-etoile.md`](schema-etoile.md).

## 6. Pseudonymisation

- Fonction : **HMAC-SHA256** avec la clé secrète `PSEUDO_SALT` (variable de `.env`) appliquée au
  champ `user`, résultat en hexadécimal minuscule (64 caractères). Sur le serveur DataPulse, la clé
  s'appelle `HASH_SALT` ; dans Airflow, c'est la variable `g3_hash_salt` (§0).
- Une seule implémentation, dans `common/pseudonymize.py` (#16), utilisée par le producteur, le
  streaming et le batch : le même utilisateur a donc le même `user_hash` partout.
- HMAC plutôt qu'un simple `sha256(sel + user)` : c'est la construction standard pour un hachage
  à clé secrète.
- Terme unique dans tous les documents : **HMAC-SHA256**. La formule « SHA-256 + sel » encore
  présente dans `CONTRIBUTING.md` §9 désigne cette même construction (sa mise à jour passe par
  une modification du contrat, donc par l'approbation des 4 membres).

## 7. Wikis suivis

`frwiki`, `enwiki`, `eswiki`, `dewiki`, `arwiki`, `ptwiki`, `wowiki` (silver et gold).
Bronze conserve **tous** les wikis ; le volume batch exigé est compté sur bronze.

## 8. Elasticsearch

- Index quotidiens : `wikipulse-<famille>-AAAA.MM.JJ`, lus via l'alias `wikipulse-<famille>`
  (familles prévues : `temps-reel`, `croise`, `batch`).
- Le mapping de chaque famille est défini dans `serving/` (#24).
- Aucun index ne contient de `user_hash` : uniquement des comptages.

## Streaming (spark/streaming/streaming_job.py)

- `spark.sql.shuffle.partitions` = 8, figé par le checkpoint (pour le changer : supprimer `/checkpoints/streaming_*`).
- Déclenchement : un micro-lot par minute (`INTERVALLE`). Mesuré sur x86 : un lot prend 35 à 60 s avec 4 requêtes,
  Elasticsearch et Iceberg, donc 30 s ne tenait pas (revue #87). Les fenêtres de l'indicateur 1 restent d'une minute.
- Quatre requêtes, chacune avec son checkpoint : `streaming_es_ind1`, `streaming_es_ind2`, `streaming_es_ind3`,
  `streaming_es_ind6` (`streaming_ind*` pour la sortie console seule). Les indicateurs 4 et 5 n'ont pas de requête
  propre : ils sont calculés dans le micro-lot de l'indicateur 1 (4) et de l'indicateur 3 (5), donc sans état ni
  checkpoint supplémentaire.
- Indicateur 3 : seulement les 7 wikis suivis (`WIKIS_SUIVIS`) et `namespace == 0` (articles).
- Indicateur 6 : fenêtre d'une heure, pas d'une minute, 7 wikis suivis.
- `STREAMING_SORTIE` : `console` (défaut), `elasticsearch`, `iceberg`, ou plusieurs séparées par une virgule
  (`elasticsearch,iceberg` en production). Ajouter ou retirer une sortie ne change pas le checkpoint.
- Elasticsearch : ind1 à ind3 dans `wikipulse-temps-reel-*`, ind4 à ind6 dans `wikipulse-croise-*`. `_id` =
  SHA-1 de (indicateur, début de fenêtre, wiki[, titre]) : une fenêtre recalculée remplace son document.
- Iceberg : `lake.gold.indicateurs_temps_reel` (`sql/gold_indicateurs.sql`), écrite en `MERGE` sur la même clé.
- Références historiques (tables gold, reconstruites chaque jour par `spark/batch/references_historiques.py`) :
  `ref_modifs_horaires` (ind4), `ref_vues_pages` (ind5), `ref_vues_horaires` (ind6). Détail du calcul :
  [`rapport/indicateurs-croises.md`](rapport/indicateurs-croises.md).
