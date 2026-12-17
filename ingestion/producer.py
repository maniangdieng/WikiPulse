"""Producteur EventStreams Wikimedia -> Kafka (topic wiki.recentchange).

Se connecte au flux public SSE `https://stream.wikimedia.org/v2/stream/recentchange`,
filtre les wikis suivis (`WIKIS_SUIVIS`), retire les champs sensibles
(`CHAMPS_RETIRES`), pseudonymise `user` (HMAC-SHA256 via `common.pseudonymize`),
puis publie dans Kafka avec une clé de partition = `wiki`.

Reconnexion automatique en cas de coupure réseau, avec reprise via l'en-tête
SSE `Last-Event-ID` (le dernier identifiant traité est mémorisé dans un fichier).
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
ARCHIVE_ROOT = Path(os.environ.get("ARCHIVE_ROOT", "/app/archive"))
LAST_SEND_FILE = ARCHIVE_ROOT / "_last_send.txt"
LAST_EVENT_ID_FILE = ARCHIVE_ROOT / "_producer_last_event_id.txt"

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


def _on_send_error(exc: KafkaError) -> None:
    """Callback appelé par KafkaProducer quand un envoi échoue (asynchrone)."""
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
    )


def lire_dernier_id() -> str | None:
    """Relit le dernier identifiant SSE traité (None au premier démarrage)."""
    try:
        valeur = LAST_EVENT_ID_FILE.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return valeur or None


def ecrire_dernier_id(event_id: str) -> None:
    """Mémorise le dernier identifiant SSE traité, pour reprendre après coupure.

    Écriture atomique (fichier temporaire puis remplacement) pour éviter
    un fichier tronqué si le conteneur s'arrête pendant l'écriture.
    """
    try:
        LAST_EVENT_ID_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = LAST_EVENT_ID_FILE.with_suffix(".tmp")
        tmp.write_text(event_id, encoding="utf-8")
        os.replace(tmp, LAST_EVENT_ID_FILE)
    except OSError as exc:
        logger.warning("Impossible d'écrire %s : %s", LAST_EVENT_ID_FILE, exc)


def collecter(producer: KafkaProducer, stop: dict[str, bool]) -> None:
    """Boucle de lecture SSE avec reconnexion automatique et reprise Last-Event-ID."""
    envoyes = 0
    dernier_log = time.monotonic()

    while not stop["flag"]:
        response = None
        try:
            # Relu à chaque tentative : on reprend là où on s'était arrêté.
            headers = {"Accept": "text/event-stream", "User-Agent": USER_AGENT}
            dernier_id = lire_dernier_id()
            if dernier_id:
                headers["Last-Event-ID"] = dernier_id
                logger.info("Reprise depuis Last-Event-ID=%s", dernier_id)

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

                # On mémorise l'id même pour les wikis non suivis : sinon,
                # après une coupure, on rejouerait tous les événements filtrés.
                if msg.id:
                    ecrire_dernier_id(msg.id)

                maintenant = time.monotonic()
                if maintenant - dernier_log >= 60:
                    logger.info("%d messages publiés dans %s", envoyes, TOPIC_RECENTCHANGE)
                    dernier_log = maintenant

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
        collecter(producer, stop)
    finally:
        producer.flush(timeout=10)
        producer.close()
        logger.info("Producteur Kafka fermé.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
