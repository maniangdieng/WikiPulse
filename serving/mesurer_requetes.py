"""Mesure du temps de réponse des requêtes du tableau de bord (#24, critère < 1 s).

    python -m serving.mesurer_requetes            # ELASTIC_PASSWORD et ELASTICSEARCH_URL_LOCAL dans .env

Chaque requête est celle qu'une visualisation Kibana envoie (dashboard/generer_export.py), écrite en
DSL Elasticsearch : même alias, mêmes filtres, mêmes agrégations. Elle est mesurée après une exécution
de chauffe, car le tableau de bord se rafraîchit toutes les 30 s. Le programme affiche le temps mesuré
par Elasticsearch (`took`) et le temps vu du client, et sort avec le code 1 si l'une dépasse 1 s.
À lancer sur la plateforme chargée, avec les captures pour le chapitre 8 du rapport.
"""

from __future__ import annotations

import os
import sys
import time

from common.config import charger_config

SEUIL_MS = 1000

# Alias wikipulse-… en local, g3-… sur le serveur DataPulse (#95)
_CFG = charger_config()
TEMPS_REEL = _CFG.alias_es("temps-reel")
CROISE = _CFG.alias_es("croise")
BATCH = _CFG.alias_es("batch")


def _indicateur(nom, *autres):
    return {"bool": {"filter": [{"term": {"indicateur": nom}}, *autres]}}


def _recent(minutes_debut, minutes_fin=0):
    """Fenêtres qui ont commencé entre il y a `minutes_debut` et `minutes_fin` minutes."""
    return {"range": {"fenetre_debut": {"gte": f"now-{minutes_debut}m", "lte": f"now-{minutes_fin}m"}}}


# (nom, alias, corps de la requête)
REQUETES = [
    (
        "ind1 : modifications par minute, 60 min, par wiki",
        TEMPS_REEL,
        {
            "size": 0,
            "query": _indicateur("ind1", _recent(60)),
            "aggs": {
                "minutes": {
                    "date_histogram": {"field": "fenetre_debut", "fixed_interval": "1m"},
                    "aggs": {
                        "wikis": {
                            "terms": {"field": "wiki", "size": 10},
                            "aggs": {"n": {"sum": {"field": "nb_modifications"}}},
                        }
                    },
                }
            },
        },
    ),
    (
        "ind2 : part de robots et d'humains, 15 min",
        TEMPS_REEL,
        {
            "size": 0,
            "query": _indicateur("ind2", _recent(15)),
            "aggs": {
                "wikis": {
                    "terms": {"field": "wiki", "size": 10},
                    "aggs": {
                        "bots": {"sum": {"field": "nb_bots"}},
                        "humains": {"sum": {"field": "nb_humains"}},
                    },
                }
            },
        },
    ),
    (
        "ind3 : 10 pages les plus modifiées sur 15 min",
        TEMPS_REEL,
        {
            "size": 0,
            "query": _indicateur("ind3", {"term": {"wiki": "frwiki"}}, _recent(16, 13)),
            "aggs": {
                "pages": {
                    "terms": {"field": "titre.keyword", "size": 10, "order": {"n": "desc"}},
                    "aggs": {"n": {"max": {"field": "nb_modifications"}}},
                }
            },
        },
    ),
    (
        "ind4 : écart à la moyenne historique, 15 min, par wiki",
        CROISE,
        {
            "size": 0,
            "query": _indicateur("ind4", _recent(15)),
            "aggs": {
                "wikis": {
                    "terms": {"field": "wiki", "size": 10},
                    "aggs": {
                        "ecart": {"avg": {"field": "ecart_pct"}},
                        "reference": {"terms": {"field": "reference", "size": 2}},
                        "jours": {"max": {"field": "nb_jours_historique"}},
                    },
                }
            },
        },
    ),
    (
        "ind5 : pages modifiées et vues moyennes par jour",
        CROISE,
        {
            "size": 0,
            "query": _indicateur("ind5", {"term": {"wiki": "frwiki"}}, _recent(16, 13)),
            "aggs": {
                "pages": {
                    "terms": {"field": "titre.keyword", "size": 10, "order": {"n": "desc"}},
                    "aggs": {
                        "n": {"max": {"field": "nb_modifications"}},
                        "vues": {"max": {"field": "vues_moyennes_jour"}},
                    },
                }
            },
        },
    ),
    (
        "ind6 : modifications pour 100 000 vues, dernière heure",
        CROISE,
        {
            "size": 0,
            "query": _indicateur("ind6", _recent(5)),
            "aggs": {
                "wikis": {
                    "terms": {"field": "wiki", "size": 10},
                    "aggs": {"i": {"max": {"field": "modifs_pour_100k_vues"}}},
                }
            },
        },
    ),
    (
        "ind7 : top 20 des articles d'un wiki, par jour",
        BATCH,
        {
            "size": 20,
            "query": _indicateur("ind7", {"term": {"wiki": "frwiki"}}),
            "sort": [{"jour": "desc"}, {"rang": "asc"}],
            "_source": ["jour", "rang", "titre", "vues"],
        },
    ),
    (
        "ind8 : répartition des consultations par accès",
        BATCH,
        {
            "size": 0,
            "query": _indicateur("ind8"),
            "aggs": {
                "wikis": {
                    "terms": {"field": "wiki", "size": 10},
                    "aggs": {
                        "acces": {
                            "terms": {"field": "acces", "size": 3},
                            "aggs": {"v": {"sum": {"field": "vues"}}},
                        }
                    },
                }
            },
        },
    ),
    (
        "ind9 : carte de chaleur heure x jour de semaine",
        BATCH,
        {
            "size": 0,
            "query": _indicateur("ind9", {"term": {"wiki": "frwiki"}}),
            "aggs": {
                "jours": {
                    "terms": {"field": "jour_semaine", "size": 7},
                    "aggs": {
                        "heures": {
                            "terms": {"field": "heure", "size": 24},
                            "aggs": {"v": {"sum": {"field": "vues"}}},
                        }
                    },
                }
            },
        },
    ),
    (
        "recherche par titre d'article (champ text)",
        CROISE,
        {
            "size": 10,
            "query": {"match": {"titre": "paris"}},
            "_source": ["titre", "wiki", "nb_modifications"],
        },
    ),
]


def champs_utilises(corps) -> set[str]:
    """Tous les champs cités dans une requête (« field », « term », « match », « range », tris)."""
    trouves: set[str] = set()
    if isinstance(corps, dict):
        for cle, valeur in corps.items():
            if cle == "field" and isinstance(valeur, str):
                trouves.add(valeur)
            elif cle in {"term", "match", "range"} and isinstance(valeur, dict):
                trouves.update(valeur)
            elif cle == "sort":
                for tri in valeur:
                    trouves.update(tri if isinstance(tri, dict) else {tri})
            elif cle == "terms" and isinstance(valeur, dict) and "field" in valeur:
                trouves.add(valeur["field"])
            trouves |= champs_utilises(valeur)
    elif isinstance(corps, list):
        for element in corps:
            trouves |= champs_utilises(element)
    return trouves


def main() -> int:
    from elasticsearch import Elasticsearch  # import tardif : les tests n'ont pas besoin du client

    client = Elasticsearch(
        os.environ.get("ELASTICSEARCH_URL_LOCAL") or _CFG.elasticsearch_url,
        basic_auth=_CFG.identifiants_es(),
    )
    lentes = 0
    print(f"{'requête':<60} {'took':>7} {'client':>8}  résultat")
    for nom, alias, corps in REQUETES:
        # Une première exécution, non mesurée, charge les caches d'Elasticsearch : le tableau de bord
        # se rafraîchit toutes les 30 s, donc ce qui compte est le temps d'une requête « à chaud ».
        client.search(index=alias, ignore_unavailable=True, **corps)
        debut = time.perf_counter()
        reponse = client.search(index=alias, ignore_unavailable=True, **corps)
        client_ms = (time.perf_counter() - debut) * 1000
        lente = max(reponse["took"], client_ms) >= SEUIL_MS
        lentes += lente
        print(f"{nom:<60} {reponse['took']:>5} ms {client_ms:>6.0f} ms  {'LENTE' if lente else 'ok'}")
    return 1 if lentes else 0


if __name__ == "__main__":
    sys.exit(main())
