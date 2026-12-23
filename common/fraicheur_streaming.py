"""Contrôle de fraîcheur des indicateurs du streaming (issue #27)."""

from datetime import UTC, datetime

import requests

from common.config import charger_config
from common.logs import get_logger

FAMILLE_TEMPS_REEL = "temps-reel"  # alias wikipulse-temps-reel, g3-temps-reel sur le serveur
SEUIL_MINUTES = 5


def dernier_horodatage():
    """Récupérer le dernier horodatage de l'indicateur 1."""
    cfg = charger_config()

    requete = {
        "size": 1,
        "query": {
            "term": {"indicateur": "ind1"}
        },
        "sort": [
            {"fenetre_debut": {"order": "desc"}}
        ],
        "_source": ["fenetre_debut"],
    }

    reponse = requests.post(
        f"{cfg.elasticsearch_url.rstrip('/')}/{cfg.alias_es(FAMILLE_TEMPS_REEL)}/_search",
        json=requete,
        auth=cfg.identifiants_es(),
        timeout=10,
    )

    reponse.raise_for_status()

    documents = reponse.json()["hits"]["hits"]

    if not documents:
        raise RuntimeError(
            "Aucune donnée streaming disponible dans Elasticsearch"
        )

    horodatage = documents[0]["_source"]["fenetre_debut"]

    return datetime.fromisoformat(
        horodatage.replace("Z", "+00:00")
    )


def verifier_fraicheur(dernier, maintenant, seuil=SEUIL_MINUTES):
    """Vérifier que le retard reste inférieur au seuil autorisé."""
    retard = (maintenant - dernier).total_seconds() / 60

    if retard < 0:
        raise RuntimeError(
            "Horodatage streaming situé dans le futur"
        )

    if retard >= seuil:
        raise RuntimeError(
            f"ALERTE WikiPulse : streaming en retard de "
            f"{retard:.2f} minutes (seuil : {seuil} minutes)"
        )

    return retard


def controler_streaming():
    """Exécuter le contrôle de fraîcheur du streaming."""
    log = get_logger("fraicheur_streaming")

    dernier = dernier_horodatage()

    retard = verifier_fraicheur(
        dernier,
        datetime.now(UTC),
    )

    log.info(
        "Streaming opérationnel : retard de %.2f minutes",
        retard,
    )

    return retard
