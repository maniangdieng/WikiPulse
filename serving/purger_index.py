"""Rétention des index Elasticsearch : supprime les index quotidiens trop anciens (#24).

    python serving/purger_index.py --simuler     # affiche ce qui serait supprimé
    python serving/purger_index.py               # supprime

La date est lue dans le nom de l'index (wikipulse-<famille>-AAAA.MM.JJ), pas dans sa date de création :
un index batch rechargé aujourd'hui pour le 1er novembre reste daté du 1er novembre. Seuls les index
qui portent ce motif sont concernés ; les alias, Kibana et les index système ne sont jamais touchés.

Durées (jours) : le temps réel n'a de valeur que récente ; les indicateurs batch couvrent une période
fixe du 1er au 14 novembre et doivent rester interrogeables pendant toute la fenêtre de correction
(J à J+30, puis marge).
"""

from __future__ import annotations

import argparse
import os
import re
from datetime import date, datetime, timedelta, timezone

RETENTION_JOURS = {"temps-reel": 14, "croise": 14, "batch": 120}

MOTIF = re.compile(r"^wikipulse-(?P<famille>[a-z-]+)-(?P<annee>\d{4})\.(?P<mois>\d{2})\.(?P<jour>\d{2})$")


def index_a_supprimer(noms, aujourdhui: date, retention=RETENTION_JOURS) -> list[str]:
    """Noms d'index plus vieux que la durée de rétention de leur famille (triés)."""
    a_supprimer = []
    for nom in noms:
        trouve = MOTIF.match(nom)
        if not trouve or trouve["famille"] not in retention:
            continue
        try:
            jour = date(int(trouve["annee"]), int(trouve["mois"]), int(trouve["jour"]))
        except ValueError:  # 2026.02.30 : nom qui ressemble à un index quotidien sans en être un
            continue
        if jour < aujourdhui - timedelta(days=retention[trouve["famille"]]):
            a_supprimer.append(nom)
    return sorted(a_supprimer)


def main() -> None:
    from elasticsearch import Elasticsearch  # import tardif : le reste marche sans la bibliothèque

    parser = argparse.ArgumentParser()
    parser.add_argument("--simuler", action="store_true", help="affiche sans supprimer")
    simuler = parser.parse_args().simuler

    client = Elasticsearch(
        os.environ.get("ELASTICSEARCH_URL_LOCAL")
        or os.environ.get("ELASTICSEARCH_URL", "http://localhost:9200"),
        basic_auth=("elastic", os.environ["ELASTIC_PASSWORD"]),
    )
    noms = [ligne["index"] for ligne in client.cat.indices(index="wikipulse-*", h="index", format="json")]
    # timezone.utc et non datetime.UTC, absent de Python 3.10 (image Spark)
    aujourdhui = datetime.now(timezone.utc).date()  # noqa: UP017
    for nom in index_a_supprimer(noms, aujourdhui):
        print(("à supprimer : " if simuler else "suppression : ") + nom)
        if not simuler:
            client.indices.delete(index=nom)


if __name__ == "__main__":
    main()
