"""API REST WikiPulse (bonus, issue #29) : lit les indicateurs temps réel dans Elasticsearch.

Routes :
  GET /health                              état de l'API et d'Elasticsearch
  GET /indicateurs/modifications-par-minute   indicateur 1 : modifications par minute et par wiki
  GET /indicateurs/part-bots                  indicateur 2 : part de robots / humains par wiki (5 min)
  GET /indicateurs/pages-top                  indicateur 3 : pages les plus modifiées sur 15 min

Les données viennent de l'alias `wikipulse-temps-reel` (écrit par spark/streaming/streaming_job.py),
`g3-temps-reel` sur le serveur DataPulse.
Aucun identifiant d'utilisateur n'existe dans ces index : l'API ne renvoie que des comptages.
Documentation OpenAPI : /docs (Swagger) et /openapi.json.
"""

import os
from datetime import datetime, timedelta
from typing import Annotated

from elasticsearch import Elasticsearch
from fastapi import Depends, FastAPI, HTTPException, Query, Response

# Même règle que common/config.py (#95), recopiée ici car l'image de l'API ne contient que api/ :
# sans GROUPE, noms locaux ; avec GROUPE=g3 (serveur DataPulse), index g3-* et compte g3.
_GROUPE = os.environ.get("GROUPE", "").strip()
PREFIXE_INDEX = os.environ.get("ES_INDEX_PREFIX", "").strip() or (f"{_GROUPE}-" if _GROUPE else "wikipulse-")
ALIAS = PREFIXE_INDEX + "temps-reel"
FORMAT_DATE = "%Y-%m-%dT%H:%M:%SZ"  # même format que le job streaming (UTC)

MINUTES_MAX = 240
# Une ligne par minute et par wiki suivi (7) : 240 min x 7 wikis = 1 680 lignes, jamais coupées
TAILLE_MAX_IND1 = 2000

# Nom du wiki, par exemple frwiki : lettres minuscules et chiffres seulement.
Wiki = Annotated[str | None, Query(pattern=r"^[a-z0-9_]{2,30}$", description="Ex. : frwiki")]

app = FastAPI(
    title="WikiPulse API",
    description="Indicateurs temps réel de l'activité de Wikipédia (lecture seule).",
    version="0.1.0",
    # Derrière Caddy (/api), mettre API_ROOT_PATH=/api pour que /docs trouve /openapi.json.
    root_path=os.environ.get("API_ROOT_PATH", ""),
)


def get_client() -> Elasticsearch:
    """Client Elasticsearch (remplacé par un faux client dans les tests)."""
    return Elasticsearch(
        os.environ.get("ELASTICSEARCH_URL", "http://elasticsearch:9200"),
        basic_auth=(
            os.environ.get("ES_USERNAME") or os.environ.get("ELASTIC_USER") or _GROUPE or "elastic",
            os.environ.get("ES_PASSWORD") or os.environ["ELASTIC_PASSWORD"],
        ),
        request_timeout=5,
        max_retries=0,  # sans cela, 3 nouvelles tentatives : /health met ~32 s à répondre 503
    )


Client = Annotated[Elasticsearch, Depends(get_client)]


def _chercher(client, **requete):
    """Interroge l'alias ; si Elasticsearch ne répond pas, renvoie 503 au lieu d'une erreur 500."""
    try:
        return client.search(index=ALIAS, ignore_unavailable=True, **requete)
    except Exception as erreur:  # noqa: BLE001 : toute panne d'Elasticsearch devient un 503
        raise HTTPException(status_code=503, detail="Elasticsearch indisponible") from erreur


def _filtres(indicateur, wiki):
    filtres = [{"term": {"indicateur": indicateur}}]
    if wiki:
        filtres.append({"term": {"wiki": wiki}})
    return filtres


def _sources(reponse):
    return [hit["_source"] for hit in reponse["hits"]["hits"]]


@app.get("/health", tags=["supervision"])
def health(client: Client, reponse: Response):
    """200 si Elasticsearch répond dans le périmètre du groupe, 503 sinon.

    On interroge nos propres index (g3-* via ES_INDEX_PREFIX) et non l'état du cluster :
    le compte g3 n'a pas le privilège cluster `monitor`, donc `cluster.health()` renverrait
    403 et ferait croire, à tort, qu'Elasticsearch est injoignable (healthcheck en échec).
    `count` sur le motif g3-* reste dans notre périmètre et répond 200 même sans aucun index.
    """
    try:
        client.count(index=f"{PREFIXE_INDEX}*")
    except Exception:  # noqa: BLE001
        reponse.status_code = 503
        return {"statut": "ko", "elasticsearch": "injoignable"}
    return {"statut": "ok", "elasticsearch": "disponible"}


@app.get("/indicateurs/modifications-par-minute", tags=["indicateurs"])
def modifications_par_minute(
    client: Client,
    wiki: Wiki = None,
    minutes: Annotated[int, Query(ge=1, le=MINUTES_MAX, description="Durée à remonter")] = 60,
):
    """Indicateur 1 : nombre de modifications par minute (fenêtre fixe d'1 min), par wiki."""
    filtres = _filtres("ind1", wiki)
    filtres.append({"range": {"fenetre_debut": {"gte": f"now-{minutes}m"}}})
    reponse = _chercher(
        client,
        query={"bool": {"filter": filtres}},
        sort=[{"fenetre_debut": "desc"}],
        size=TAILLE_MAX_IND1,
        source_includes=["wiki", "fenetre_debut", "fenetre_fin", "nb_modifications"],
    )
    return {"indicateur": "ind1", "resultats": _sources(reponse)}


@app.get("/indicateurs/part-bots", tags=["indicateurs"])
def part_bots(client: Client, wiki: Wiki = None):
    """Indicateur 2 : part de robots et d'humains par wiki, dernière fenêtre de 5 min de chaque wiki."""
    reponse = _chercher(
        client,
        query={"bool": {"filter": _filtres("ind2", wiki)}},
        size=0,
        aggs={
            "par_wiki": {
                "terms": {"field": "wiki", "size": 50},
                "aggs": {
                    "derniere": {
                        "top_hits": {
                            "size": 1,
                            "sort": [{"fenetre_debut": "desc"}],
                            "_source": [
                                "wiki",
                                "fenetre_debut",
                                "fenetre_fin",
                                "nb_total",
                                "nb_bots",
                                "nb_humains",
                                "part_bots",
                            ],  # fmt: skip
                        }
                    }
                },
            }
        },
    )
    # Sans index (flux pas encore écrit), Elasticsearch ne renvoie pas la clé « aggregations »
    groupes = reponse.get("aggregations", {}).get("par_wiki", {}).get("buckets", [])
    resultats = [groupe["derniere"]["hits"]["hits"][0]["_source"] for groupe in groupes]
    return {"indicateur": "ind2", "resultats": resultats}


@app.get("/indicateurs/pages-top", tags=["indicateurs"])
def pages_top(
    client: Client,
    wiki: Annotated[str, Query(pattern=r"^[a-z0-9_]{2,30}$", description="Ex. : frwiki")],
    limite: Annotated[int, Query(ge=1, le=50)] = 10,
):
    """Indicateur 3 : les pages les plus modifiées sur 15 min (fenêtre glissante d'1 min).

    Elasticsearch contient une fenêtre de 15 min par minute. La fenêtre qui couvre
    les 15 dernières minutes commence 14 minutes avant le début de la fenêtre la plus récente
    (celle-ci ne contient que la dernière minute). Le classement se fait ici, à la lecture :
    le job streaming n'écrit que des comptes par page.
    """
    derniere = _chercher(
        client,
        query={"bool": {"filter": _filtres("ind3", wiki)}},
        sort=[{"fenetre_debut": "desc"}],
        size=1,
        source_includes=["fenetre_debut"],
    )
    hits = _sources(derniere)
    if not hits:
        return {"indicateur": "ind3", "wiki": wiki, "fenetre_debut": None, "resultats": []}

    plus_recent = datetime.strptime(hits[0]["fenetre_debut"], FORMAT_DATE)
    debut = (plus_recent - timedelta(minutes=14)).strftime(FORMAT_DATE)
    for candidat in (debut, hits[0]["fenetre_debut"]):  # repli : flux démarré depuis moins de 15 min
        filtres = _filtres("ind3", wiki) + [{"term": {"fenetre_debut": candidat}}]
        reponse = _chercher(
            client,
            query={"bool": {"filter": filtres}},
            sort=[{"nb_modifications": "desc"}],
            size=limite,
            source_includes=["titre", "nb_modifications", "fenetre_debut", "fenetre_fin"],
        )
        resultats = _sources(reponse)
        if resultats:
            break
    return {"indicateur": "ind3", "wiki": wiki, "fenetre_debut": candidat, "resultats": resultats}
