"""Producteur EventStreams Wikimedia vers Kafka (local et DataPulse, #96).

Le producteur autonome ne crée aucune archive brute. Sur le serveur partagé,
la position SSE est conservée en mémoire uniquement ; en local, les fichiers
de position et de healthcheck restent disponibles.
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
from confluent_kafka import KafkaException, Producer

from common.config import (
    CHAMPS_RETIRES,
    TOPIC_RECENTCHANGE,
    WIKIS_SUIVIS,
    charger_config,
    groupe,
    sel_pseudonymisation,
)
from common.logs import get_logger
from common.pseudonymize import pseudonymiser

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = "WikiPulse/1.0 (https://github.com/maniangdieng/WikiPulse)"
RECONNECT_DELAY_S = 5
REQUEST_TIMEOUT_S = 30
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
    evenement["user_hash"] = pseudonymiser(user) if user is not None else None
    return evenement


def construire_producteur(bootstrap: str) -> Producer:
    """Client Confluent et file d'attente bornée pour le conteneur léger."""
    return Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,
        "acks": "all",
        "partitioner": "murmur2_random",
        "linger.ms": 50,
        "queue.buffering.max.kbytes": 8192,
        "queue.buffering.max.messages": 5000,
        "message.timeout.ms": 30000,
    })


def lire_dernier_id() -> str | None:
    """Relit le dernier identifiant SSE traité en local."""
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
    except OSError:
        logger.warning("Impossible de sauvegarder la position SSE")


def marquer_envoi() -> None:
    """Met à jour le healthcheck seulement après confirmation Kafka."""
    try:
        LAST_SEND_FILE.parent.mkdir(parents=True, exist_ok=True)
        LAST_SEND_FILE.touch()
    except OSError:
        logger.warning("Impossible de mettre à jour le healthcheck Kafka")


def lire_evenements(response, dernier_id: str | None = None):
    """Lit les champs data et id SSE, sans dépendre de sseclient-py.

    Les événements sont séparés par une ligne vide. Les commentaires et
    les événements incomplets en fin de connexion sont ignorés.
    """
    donnees = []
    premiere_ligne = True
    for brut in response.iter_lines():
        ligne = brut.decode("utf-8")
        if premiere_ligne:
            ligne = ligne.removeprefix("\ufeff")
            premiere_ligne = False
        if not ligne:
            if donnees:
                yield "\n".join(donnees), dernier_id
                donnees = []
            continue
        if ligne.startswith(":"):
            continue
        champ, _, valeur = ligne.partition(":")
        valeur = valeur.removeprefix(" ")
        if champ == "data":
            donnees.append(valeur)
        elif champ == "id" and "\0" not in valeur:
            dernier_id = valeur or None


def publier_evenement(producer, evenement: dict[str, Any], callback) -> None:
    """Sérialise un événement déjà nettoyé et traite les confirmations."""
    producer.produce(
        TOPIC_RECENTCHANGE,
        key=cle_partition(evenement),
        value=json.dumps(evenement, ensure_ascii=False).encode("utf-8"),
        callback=callback,
    )
    producer.poll(0)


class Livraison:
    """Suit les confirmations pour ne pas avancer la position après un échec."""

    def __init__(self, persister: bool):
        self.persister = persister
        self.echec = False
        self.confirmes = 0

    def confirmer(self, erreur, _message) -> None:
        if erreur is not None:
            self.echec = True
            logger.warning("Échec de livraison Kafka")
        else:
            self.confirmes += 1
            if self.persister:
                marquer_envoi()


def sauvegarder_position(producer, dernier_id: str | None, livraison: Livraison) -> bool:
    """Ne valide la position que si les envois du lot ont été confirmés."""
    try:
        reste = producer.flush(10)
    except KafkaException:
        livraison.echec = True
        return False
    if reste or livraison.echec:
        logger.warning("Envois Kafka incomplets : position SSE non avancée")
        return False
    if dernier_id and livraison.persister:
        ecrire_dernier_id(dernier_id)
    return True


def collecter(producer: Producer, stop: dict[str, bool]) -> None:
    """Boucle SSE avec reprise depuis la dernière position validée."""
    persister = not groupe()
    position = lire_dernier_id() if persister else None
    envoyes = 0
    dernier_log = time.monotonic()

    while not stop["flag"]:
        dernier_id = position
        livraison = Livraison(persister)
        derniere_sauvegarde = time.monotonic()
        headers = {"Accept": "text/event-stream", "User-Agent": USER_AGENT}
        if position:
            headers["Last-Event-ID"] = position

        try:
            logger.info("Connexion au flux Wikimedia")
            with requests.get(
                STREAM_URL, stream=True, headers=headers, timeout=REQUEST_TIMEOUT_S
            ) as response:
                response.raise_for_status()
                for donnees, event_id in lire_evenements(response, position):
                    if stop["flag"]:
                        break

                    try:
                        evenement = json.loads(donnees)
                    except json.JSONDecodeError:
                        evenement = None

                    if isinstance(evenement, dict) and evenement.get("wiki") in WIKIS_SUIVIS:
                        evenement = nettoyer(evenement)
                        try:
                            publier_evenement(producer, evenement, livraison.confirmer)
                        except BufferError:
                            # File pleine : une courte attente, puis reprise SSE si nécessaire.
                            producer.poll(1)
                            publier_evenement(producer, evenement, livraison.confirmer)

                    dernier_id = event_id
                    maintenant = time.monotonic()
                    if livraison.echec:
                        break
                    if maintenant - derniere_sauvegarde >= SAUVEGARDE_INTERVALLE_S:
                        if not sauvegarder_position(producer, dernier_id, livraison):
                            break
                        position = dernier_id
                        derniere_sauvegarde = time.monotonic()

                    if maintenant - dernier_log >= 60:
                        logger.info(
                            "%d messages confirmés dans %s",
                            envoyes + livraison.confirmes, TOPIC_RECENTCHANGE,
                        )
                        dernier_log = maintenant

        except (requests.RequestException, UnicodeError):
            logger.warning("Flux SSE interrompu : reconnexion prévue")
        except (KafkaException, BufferError):
            livraison.echec = True
            logger.warning("Kafka indisponible : reprise depuis la dernière position validée")
        finally:
            if sauvegarder_position(producer, dernier_id, livraison):
                position = dernier_id
            envoyes += livraison.confirmes

        if not stop["flag"]:
            time.sleep(RECONNECT_DELAY_S)


def main() -> int:
    config = charger_config()
    sel_pseudonymisation()
    producer = construire_producteur(config.kafka_bootstrap)
    stop = {"flag": False}

    def _arreter(*_args: Any) -> None:
        logger.info("Signal d'arrêt reçu, fermeture propre")
        stop["flag"] = True

    signal.signal(signal.SIGTERM, _arreter)
    signal.signal(signal.SIGINT, _arreter)

    try:
        collecter(producer, stop)
    finally:
        reste = producer.flush(10)
        if reste:
            logger.warning("%d messages Kafka non confirmés à l'arrêt", reste)
        logger.info("Producteur Kafka arrêté")
    return 0


if __name__ == "__main__":
    sys.exit(main())
