# api/ — API FastAPI, bonus (#29, @MameDiarra-D)

Trois routes d'indicateurs lues dans Elasticsearch (alias `wikipulse-temps-reel`) et une route `/health`.
Service Docker : `infra/api/compose.yml` (profil `restitution`, plafond 100 Mo).

| Route | Indicateur | Paramètres |
|---|---|---|
| `GET /indicateurs/modifications-par-minute` | 1 : modifications par minute et par wiki | `wiki`, `minutes` (1-240, défaut 60) |
| `GET /indicateurs/part-bots` | 2 : part de robots / humains (fenêtre 5 min) | `wiki` |
| `GET /indicateurs/pages-top` | 3 : pages les plus modifiées sur 15 min | `wiki` (obligatoire), `limite` (1-50, défaut 10) |
| `GET /health` | état de l'API et d'Elasticsearch | – (200, ou 503 si ES injoignable ou rouge) |

Documentation OpenAPI : `/docs` (Swagger) et `/openapi.json`.

## Lancer

```bash
make up PROFILS=restitution            # Elasticsearch + Kibana + API
curl http://localhost:8000/health
curl "http://localhost:8000/indicateurs/pages-top?wiki=frwiki"
```

Hors Docker : `pip install -r api/requirements.txt`, puis
`ELASTIC_PASSWORD=... ELASTICSEARCH_URL=http://localhost:9200 uvicorn api.main:app --reload`.

## Choix

- Aucune donnée personnelle : les index ne contiennent que des comptages (`docs/conventions.md` §8).
- Top 10 de l'indicateur 3 calculé à la lecture : le streaming n'écrit que les comptes par page.
  La fenêtre de 15 min qui couvre « maintenant » commence 14 min avant la fenêtre la plus récente.
- Derrière Caddy : `API_ROOT_PATH=/api` dans `.env` en production (Caddy retire le préfixe `/api`).
- Tests : `pytest tests/test_api.py` (faux Elasticsearch, aucun service nécessaire).
