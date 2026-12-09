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

Tout tourne dans Docker Compose, derrière un seul point d'entrée HTTPS (Caddy). Détails :
[`docs/fiche-cadrage-G3-T3-v2.pdf`](docs/fiche-cadrage-G3-T3-v2.pdf) (corrigée après le retour de
l'enseignante : [`docs/retour-cadrage.md`](docs/retour-cadrage.md)).

## Démarrage

> À compléter au fil des sprints (issues de l'étape 9 et du déploiement).

```bash
git clone https://github.com/maniangdieng/WikiPulse.git
cd WikiPulse
cp .env.example .env      # puis renseigner les vraies valeurs
docker compose up -d
./verify.sh
```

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
