"""Collecteur EventStreams Wikimedia -> Kafka (topic wiki.recentchange).

Se connecte au flux public SSE `https://stream.wikimedia.org/v2/stream/recentchange`,
filtre les wikis suivis (`WIKIS_SUIVIS`), retire les champs sensibles
(`CHAMPS_RETIRES`), pseudonymise `user` (HMAC-SHA256 via `common.pseudonymize`),
puis publie dans Kafka avec une clé de partition = `wiki`.

Reconnexion automatique en cas de coupure réseau.
"""

from __future__ import annotations

import json
import signal
import sys
import time
from typing import Any

import sseclient
import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

from common.config import (
    CHAMPS_RETIRES,
    TOPIC_RECENTCHANGE,
    WIKIS_SUIVIS,
    charger_config,
    sel_pseudonymisation,
)
from common.logs import get_logger
from common.pseudonymize import pseudonymiser

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
RECONNECT_DELAY_S = 5
REQUEST_TIMEOUT_S = 60

logger = get_logger(__name__)


def cle_partition(evenement: dict[str, Any]) -> bytes:
    """Clé de partition Kafka : le wiki (ex. b'frwiki')."""
    return str(evenement.get("wiki") or "unknown").encode("utf-8")


def nettoyer(evenement: dict[str, Any]) -> dict[str, Any]:
    """Retire les champs sensibles et remplace `user` par `user_hash`."""
    user = evenement.get("user")
    for champ in CHAMPS_RETIRES:
        evenement.pop(champ, None)
    if user is not None:
        evenement["user_hash"] = pseudonymiser(user)
    else:
        evenement["user_hash"] = None
    return evenement


def construire_producteur(bootstrap: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k if isinstance(k, bytes) else str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=50,
        request_timeout_ms=30000,
    )


def collecter(config, producer: KafkaProducer, stop: dict[str, bool]) -> None:
    """Boucle de lecture SSE avec reconnexion automatique."""
    headers = {"Accept": "text/event-stream", "User-Agent": "WikiPulse/1.0 (projet M2)"}
    while not stop["flag"]:
        response = None
        try:
            logger.info("Connexion à %s", STREAM_URL)
            response = requests.get(
                STREAM_URL, stream=True, headers=headers, timeout=REQUEST_TIMEOUT_S
            )
            response.raise_for_status()
            client = sseclient.SSEClient(response)

            for msg in client.events():
                if stop["flag"]:
                    break
                if not msg.data or msg.data.startswith(":"):
                    continue
                try:
                    evenement = json.loads(msg.data)
                except json.JSONDecodeError:
                    logger.warning("Événement JSON invalide ignoré")
                    continue

                if evenement.get("wiki") not in WIKIS_SUIVIS:
                    continue

                evenement = nettoyer(evenement)
                try:
                    producer.send(
                        TOPIC_RECENTCHANGE,
                        key=cle_partition(evenement),
                        value=evenement,
                    )
                except KafkaError as exc:
                    logger.error("Échec d'envoi Kafka : %s", exc)

        except requests.RequestException as exc:
            logger.warning("Flux interrompu (%s) — reconnexion dans %ds", exc, RECONNECT_DELAY_S)
        except Exception as exc:
            logger.exception("Erreur inattendue : %s", exc)
        finally:
            if response is not None:
                response.close()

        if not stop["flag"]:
            time.sleep(RECONNECT_DELAY_S)


def main() -> int:
    config = charger_config()
    sel_pseudonymisation()
    producer = construire_producteur(config.kafka_bootstrap)

    stop = {"flag": False}

    def _arreter(*_args: Any) -> None:
        logger.info("Signal d'arrêt reçu, fermeture propre…")
        stop["flag"] = True

    signal.signal(signal.SIGTERM, _arreter)
    signal.signal(signal.SIGINT, _arreter)

    try:
        collecter(config, producer, stop)
    finally:
        producer.flush(timeout=10)
        producer.close()
        logger.info("Producteur Kafka fermé.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
