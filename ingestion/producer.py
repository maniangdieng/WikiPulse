"""Producteur EventStreams Wikimedia -> Kafka (topic wiki.recentchange).

Se connecte au flux public SSE recentchange, filtre les wikis suivis,
retire les champs sensibles et pseudonymise le champ user.

La clé de partition wiki:titre répartit les événements entre les partitions
tout en conservant l'ordre par page.

Reconnexion automatique avec reprise via Last-Event-ID.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any

import requests
import sseclient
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
USER_AGENT = "WikiPulse/1.0 (https://github.com/maniangdieng/WikiPulse)"
RECONNECT_DELAY_S = 5
REQUEST_TIMEOUT_S = 60
SAUVEGARDE_INTERVALLE_S = 10

ARCHIVE_ROOT = Path(os.environ.get("ARCHIVE_ROOT", "/app/archive"))
LAST_SEND_FILE = ARCHIVE_ROOT / "_last_send.txt"
LAST_EVENT_ID_FILE = ARCHIVE_ROOT / "_producer_last_event_id.txt"

logger = get_logger(__name__)


def cle_partition(evenement: dict[str, Any]) -> bytes:
    """Clé wiki:titre : répartition équilibrée et ordre par page."""
    return f"{evenement.get('wiki')}:{evenement.get('title', '')}".encode()


def nettoyer(evenement: dict[str, Any]) -> dict[str, Any]:
    """Retire les champs sensibles et remplace user par user_hash."""
    user = evenement.get("user")

    for champ in CHAMPS_RETIRES:
        evenement.pop(champ, None)

    if user is not None:
        evenement["user_hash"] = pseudonymiser(user)
    else:
        evenement["user_hash"] = None

    return evenement


def _on_send_error(exc: KafkaError) -> None:
    """Journalise les erreurs asynchrones de publication."""
    logger.error("Échec d'envoi Kafka : %s", exc)


def construire_producteur(bootstrap: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k if isinstance(k, bytes) else str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=50,
        request_timeout_ms=30000,
        max_block_ms=2000,
    )


def lire_dernier_id() -> str | None:
    """Relit le dernier identifiant SSE traité."""
    try:
        valeur = LAST_EVENT_ID_FILE.read_text(encoding="utf-8").strip()
    except OSError:
        return None

    return valeur or None


def ecrire_dernier_id(event_id: str) -> None:
    """Mémorise atomiquement le dernier identifiant SSE traité."""
    try:
        LAST_EVENT_ID_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = LAST_EVENT_ID_FILE.with_suffix(".tmp")
        tmp.write_text(event_id, encoding="utf-8")
        os.replace(tmp, LAST_EVENT_ID_FILE)
    except OSError as exc:
        logger.warning("Impossible d'écrire %s : %s", LAST_EVENT_ID_FILE, exc)


def sauvegarder_position(
    producer: KafkaProducer,
    dernier_id: str | None,
) -> None:
    """Vide les envois Kafka avant de sauvegarder la position SSE."""
    if not dernier_id:
        return

    producer.flush(timeout=10)
    ecrire_dernier_id(dernier_id)


def collecter(producer: KafkaProducer, stop: dict[str, bool]) -> None:
    """Boucle SSE avec reconnexion et sauvegarde périodique."""
    envoyes = 0
    dernier_log = time.monotonic()

    while not stop["flag"]:
        response = None
        dernier_id = lire_dernier_id()
        derniere_sauvegarde = time.monotonic()

        try:
            headers = {
                "Accept": "text/event-stream",
                "User-Agent": USER_AGENT,
            }

            if dernier_id:
                headers["Last-Event-ID"] = dernier_id
                logger.info("Reprise depuis Last-Event-ID=%s", dernier_id)

            logger.info("Connexion à %s", STREAM_URL)

            response = requests.get(
                STREAM_URL,
                stream=True,
                headers=headers,
                timeout=REQUEST_TIMEOUT_S,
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

                if evenement.get("wiki") in WIKIS_SUIVIS:
                    evenement = nettoyer(evenement)

                    producer.send(
                        TOPIC_RECENTCHANGE,
                        key=cle_partition(evenement),
                        value=evenement,
                    ).add_errback(_on_send_error)

                    envoyes += 1
                    LAST_SEND_FILE.parent.mkdir(parents=True, exist_ok=True)
                    LAST_SEND_FILE.touch()

                if msg.id:
                    dernier_id = msg.id

                maintenant = time.monotonic()

                if maintenant - derniere_sauvegarde >= SAUVEGARDE_INTERVALLE_S:
                    sauvegarder_position(producer, dernier_id)
                    derniere_sauvegarde = maintenant

                if maintenant - dernier_log >= 60:
                    logger.info(
                        "%d messages publiés dans %s",
                        envoyes,
                        TOPIC_RECENTCHANGE,
                    )
                    dernier_log = maintenant

            sauvegarder_position(producer, dernier_id)

        except requests.RequestException as exc:
            logger.warning(
                "Flux interrompu (%s) — reconnexion dans %ds",
                exc,
                RECONNECT_DELAY_S,
            )

        except KafkaError as exc:
            logger.warning(
                "Kafka indisponible (%s) — nouvelle tentative dans %ds",
                exc,
                RECONNECT_DELAY_S,
            )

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
        collecter(producer, stop)

    finally:
        try:
            producer.flush(timeout=10)
        except KafkaError as exc:
            logger.warning("Flush Kafka impossible : %s", exc)

        try:
            producer.close(timeout=5)
        except KafkaError as exc:
            logger.warning("Fermeture Kafka impossible : %s", exc)

        logger.info("Producteur Kafka fermé.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
