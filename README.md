# WikiPulse — DataPulse, Groupe 3, thème T3 « Activité de Wikipédia »

Plateforme Big Data qui croise l'historique des consultations de Wikipédia (Wikimedia Pageviews,
traité en batch) avec le flux en direct des modifications (EventStreams `recentchange`, traité en
temps réel), pour publier des indicateurs consultables en ligne.

Projet du module Big Data, Master 2 Génie Logiciel, Université Assane Seck de Ziguinchor (2025-2026).

## Questions métier

1. En ce moment, les Wikipédias suivies sont-elles plus ou moins actives que d'habitude à la même heure ?
2. Quels articles sont modifiés en masse, et s'agit-il d'articles déjà très lus ou d'un sujet qui
   vient d'apparaître dans l'actualité ?
3. Comment les consultations se répartissent-elles selon la langue, l'heure et le support
   (ordinateur, mobile web, application) ?

## Architecture (Lambda simplifiée)

```
Pageviews (.gz horaires) ─► ingestion Python (Airflow) ─► HDFS bronze ─┐
                                                                        ├─► Iceberg bronze / silver / gold ─► Elasticsearch ─► Kibana
EventStreams (SSE) ─► producteur Kafka ─► wiki.recentchange ─► Spark Structured Streaming ─┘                       └─► API FastAPI
```

Le même code tourne à deux endroits : sur le **serveur partagé DataPulse** de l'université, qui est la
plateforme évaluée, et sur nos postes avec Docker Compose. La variable `GROUPE` choisit les noms (tables, topic,
index) : voir [docs/conventions.md](docs/conventions.md), §0. Conception :
[`docs/fiche-cadrage-G3-T3-v2.pdf`](docs/fiche-cadrage-G3-T3-v2.pdf) (corrigée après le retour de
l'enseignante : [`docs/retour-cadrage.md`](docs/retour-cadrage.md)).

**Période batch retenue : 14 jours, du 1er au 14 novembre 2026** (≈ 14,7 Go de fichiers bruts compressés,
estimation). Au 1er janvier 2027, seule la journée du 4 novembre est chargée sur le serveur. Mesures et justification : [`docs/rapport/mesures-batch.md`](docs/rapport/mesures-batch.md).

## Plateforme en ligne (serveur DataPulse)

Accueil : <https://10.158.31.80/>, depuis le réseau de l'UASZ. Il mène à Kibana, Airflow, Kafdrop, JupyterHub et aux
journaux. Le navigateur peut demander d'accepter le certificat de la plateforme.

- **Pour corriger ou vérifier** : [GRADING.md](GRADING.md) (adresses, comptes, état de la plateforme, requêtes avec
  résultat attendu, emplacement de chaque exigence).
- **Vidéo de démonstration** (8 min 57 s) :
  [dossier Google Drive](https://drive.google.com/drive/folders/1FUuAgqWr-4pJefrv-a_rZrculYA3Bsa0).
- **État de la plateforme** : dans un terminal JupyterLab, à la racine du dépôt, `GROUPE=g3 ./verify.sh`
  (`ES_PASSWORD` et `AIRFLOW_PASSWORD` définis dans le terminal ou dans `.env`).

Le batch y est lancé par le DAG Airflow `g3_batch_quotidien` ([docs/airflow-datapulse.md](docs/airflow-datapulse.md)).

## Démarrage local

Prérequis : Docker avec Compose v2.20 ou plus (sous Windows : dans WSL 2), `make`, Python 3.12 et
Java 17 ou 21 pour les tests. Détails et réglages WSL : [infra/README.md](infra/README.md).

```bash
git clone https://github.com/maniangdieng/WikiPulse.git
cd WikiPulse
make env                          # crée .env depuis .env.example, puis renseigner les vraies valeurs
make up PROFILS=stockage          # démarre une couche (stockage, flux, calcul, orchestration, restitution)
make up PROFILS=stockage,calcul   # HDFS, catalogue Iceberg et Spark
./infra/spark/verifier.sh         # teste Spark + Iceberg (les deux profils démarrés)
make ps                           # état des services
make help                         # toutes les commandes
```

Toute la plateforme (`make up PROFILS=tout`) demande environ 10 Go de RAM. Sur un PC, on démarre seulement les
couches utiles.

### Charger une journée de données

Exemple pour le 4 novembre 2026 (24 fichiers, environ 1 Go). Ne garder démarrées que les couches de l'étape en cours
si la mémoire manque.

```bash
# 1. Ingestion : Wikimedia vers HDFS bronze (profils stockage et orchestration)
docker compose exec airflow-scheduler python -m ingestion.pageviews --date 2026-11-04

# 2. Tables Iceberg, une seule fois (profils stockage et calcul)
for zone in bronze silver gold; do
  docker compose exec spark-worker /opt/spark/bin/spark-sql -f /opt/wikipulse/sql/$zone.sql
done

# 3. Bronze, silver, puis gold (profils stockage et calcul)
for job in load_bronze_pageviews silver_pageviews silver_to_gold; do
  docker compose exec spark-worker /opt/spark/bin/spark-submit /opt/wikipulse/spark/batch/$job.py --date 2026-11-04 || break
done

# 4. Elasticsearch et tableau de bord (profils stockage, calcul et restitution)
bash serving/installer_modeles.sh
docker compose exec spark-worker /opt/spark/bin/spark-submit /opt/wikipulse/serving/load_gold.py --date 2026-11-04
bash dashboard/importer.sh        # puis ouvrir http://localhost:5601/app/dashboards
```

Relancer une date réécrit sa partition, sans doublon. Détails : [ingestion](docs/ingestion-pageviews.md),
[jobs Spark et flux temps réel](spark/README.md), [Elasticsearch](serving/README.md),
[tableau de bord](dashboard/README.md).

Tests (dans un environnement virtuel Python) :

```bash
python -m venv .venv && source .venv/bin/activate   # Windows : .venv\Scripts\activate
pip install -r requirements-dev.txt
make test                         # ou : python -m pytest
```

Les noms partagés (services, chemins HDFS, topic, tables) sont fixés dans
[docs/conventions.md](docs/conventions.md) et dans `common/config.py`.

## Contribuer

Lire **[CONTRIBUTING.md](CONTRIBUTING.md)** (contrat d'équipe : Scrum, branches, PR, reviews,
règles sur l'IA) avant toute contribution. Les assistants de code suivent [AGENTS.md](AGENTS.md).
La méthodologie de travail de l'équipe (Scrum, reviews, traçabilité) est décrite dans
[docs/methodologie.md](docs/methodologie.md).

## Équipe

Maniang DIENG (responsable de l'intégration), Awa Yombé MANE, Yaya DRAME, Mame Diarra DRAME.

## Sources et licences

- Wikimedia Pageviews, dumps.wikimedia.org — CC0 1.0.
- Wikimedia EventStreams `recentchange`, stream.wikimedia.org — métadonnées CC0 ; textes des
  articles sous CC BY-SA 4.0.
