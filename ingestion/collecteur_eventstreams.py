"""Collecteur brut du flux Wikimedia EventStreams (issue #42, suite #13).

Écrit les événements recentchange bruts en JSONL compressé (gzip),
un fichier par heure :
    archive/recentchange/date=AAAA-MM-JJ/heure=HH.jsonl.gz

L'heure en cours est écrite sans compression, puis compressée
au changement d'heure ou au prochain démarrage.

La publication Kafka est facultative et ne doit jamais empêcher
la collecte des archives. En cas de panne Kafka, les publications
sont suspendues pendant 60 secondes.
"""

from __future__ import annotations

import gzip
import json
import os
import shutil
import signal
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests
import sseclient

from common.logs import get_logger

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = "WikiPulse/1.0 (https://github.com/maniangdieng/WikiPulse)"
RECONNECT_DELAY_S = 5
REQUEST_TIMEOUT_S = 60
SAVE_ID_EVERY_S = 5
PAUSE_KAFKA_S = 60

ARCHIVE_ROOT = Path(os.environ.get("ARCHIVE_ROOT", "archive")) / "recentchange"
LAST_EVENT_FILE = ARCHIVE_ROOT / "_last_event_id.txt"
COUPURES_LOG = ARCHIVE_ROOT / "_coupures.log"

logger = get_logger(__name__)


def lire_last_event_id() -> str | None:
    """Lit le dernier Event ID persisté sur disque."""
    try:
        return LAST_EVENT_FILE.read_text(encoding="utf-8").strip() or None
    except FileNotFoundError:
        return None


def ecrire_last_event_id(event_id: str) -> None:
    """Persiste le dernier Event ID sur disque par écriture atomique."""
    LAST_EVENT_FILE.parent.mkdir(parents=True, exist_ok=True)
    temporaire = LAST_EVENT_FILE.with_suffix(".tmp")
    temporaire.write_text(event_id, encoding="utf-8")
    os.replace(temporaire, LAST_EVENT_FILE)


def journaliser_coupure(
    debut: datetime,
    fin: datetime,
    raison: str,
) -> None:
    """Ajoute une ligne au journal des coupures."""
    COUPURES_LOG.parent.mkdir(parents=True, exist_ok=True)
    duree = (fin - debut).total_seconds()

    ligne = (
        f"{debut.isoformat()} | {fin.isoformat()} | "
        f"durée={duree:.1f}s | {raison}\n"
    )

    with COUPURES_LOG.open("a", encoding="utf-8") as f:
        f.write(ligne)


def chemin_fichier(maintenant: datetime) -> Path:
    """Retourne le chemin du fichier horaire compressé."""
    dossier = ARCHIVE_ROOT / f"date={maintenant.strftime('%Y-%m-%d')}"
    dossier.mkdir(parents=True, exist_ok=True)
    return dossier / f"heure={maintenant.strftime('%H')}.jsonl.gz"


def chemin_temporaire(maintenant: datetime) -> Path:
    """Retourne le fichier non compressé de l'heure en cours."""
    return chemin_fichier(maintenant).with_suffix("")


def compresser(temporaire: Path) -> None:
    """Compresse le fichier JSONL puis supprime le temporaire."""
    if not temporaire.exists():
        return

    if temporaire.stat().st_size == 0:
        temporaire.unlink()
        return

    cible = temporaire.with_name(temporaire.name + ".gz")

    if cible.exists():
        # Redémarrage pendant la même heure.
        with temporaire.open("rb") as source, gzip.open(cible, "ab") as sortie:
            shutil.copyfileobj(source, sortie)
    else:
        partiel = cible.with_name(cible.name + ".part")

        with temporaire.open("rb") as source, gzip.open(partiel, "wb") as sortie:
            shutil.copyfileobj(source, sortie)

        os.replace(partiel, cible)

    temporaire.unlink()


def nettoyer_au_demarrage() -> None:
    """Nettoie les fichiers laissés par une ancienne exécution."""
    for partiel in ARCHIVE_ROOT.glob("date=*/heure=*.jsonl.gz.part"):
        partiel.unlink()

    for temporaire in sorted(ARCHIVE_ROOT.glob("date=*/heure=*.jsonl")):
        logger.info(
            "Compression du fichier laissé par l'exécution précédente : %s",
            temporaire,
        )
        compresser(temporaire)


class PublicationKafka:
    """Publication Kafka en meilleur effort, sans interrompre l'archive."""

    def __init__(self, pub: Any, producteur: Any):
        self.pub = pub
        self.producteur = producteur
        self.reprise = 0.0

    def mettre_en_pause(self, exc: Any) -> None:
        """Suspend temporairement les publications après une erreur."""
        self.reprise = time.monotonic() + PAUSE_KAFKA_S

        logger.warning(
            "Kafka indisponible (%s) : pause de %d s, l'archive continue",
            exc,
            PAUSE_KAFKA_S,
        )

    def publier(self, donnees: str) -> bool:
        """Filtre, pseudonymise et publie un événement dans Kafka."""
        from confluent_kafka import KafkaException

        # Les confirmations Confluent doivent être traitées même en pause.
        try:
            self.producteur.poll(0)
        except KafkaException as exc:
            self.mettre_en_pause(exc)
            return False
        if time.monotonic() < self.reprise:
            return False

        try:
            evenement = json.loads(donnees)
        except json.JSONDecodeError:
            return False

        if not isinstance(evenement, dict):
            return False

        if evenement.get("wiki") not in self.pub.WIKIS_SUIVIS:
            return False

        evenement = self.pub.nettoyer(evenement)

        try:
            self.pub.publier_evenement(
                self.producteur, evenement, self.confirmer,
            )
        except (KafkaException, BufferError) as exc:
            self.mettre_en_pause(exc)
            return False

        return True

    def confirmer(self, erreur, _message) -> None:
        """Le healthcheck indique une livraison confirmée, pas une mise en file."""
        if erreur is not None:
            self.mettre_en_pause(erreur)
        else:
            self.pub.marquer_envoi()

    def vider(self) -> None:
        """Vide les tampons Kafka sans interrompre l'archive."""
        from confluent_kafka import KafkaException

        if time.monotonic() < self.reprise:
            return

        try:
            if self.producteur.flush(5):
                self.mettre_en_pause("messages Kafka en attente")
        except KafkaException as exc:
            self.mettre_en_pause(exc)

    def fermer(self) -> None:
        """Vide le producteur Confluent à l'arrêt, même en pause."""
        from confluent_kafka import KafkaException

        try:
            if self.producteur.flush(5):
                logger.warning("Messages Kafka non confirmés à l'arrêt")
        except KafkaException:
            logger.warning("Flush Kafka impossible à l'arrêt")


def preparer_kafka() -> PublicationKafka | None:
    """Prépare Kafka si activé, sinon conserve uniquement l'archivage."""
    if os.environ.get("PUBLIER_KAFKA", "0") != "1":
        return None

    from confluent_kafka import KafkaException

    from common.config import charger_config, sel_pseudonymisation
    from ingestion import producer as pub

    config = charger_config()

    try:
        sel_pseudonymisation()

        producteur = pub.construire_producteur(
            config.kafka_bootstrap
        )

    except (KafkaException, RuntimeError) as exc:
        logger.warning(
            "Kafka indisponible (%s) : archivage seul",
            exc,
        )
        return None

    logger.info(
        "Publication Kafka activée (%s)",
        config.kafka_bootstrap,
    )

    return PublicationKafka(pub, producteur)


def publier(kafka: PublicationKafka, donnees: str) -> bool:
    """Publie un événement sans interrompre l'archive."""
    return kafka.publier(donnees)


def sauvegarder_position(
    fh: Any,
    dernier_id: str | None,
    kafka: PublicationKafka | None = None,
) -> None:
    """Sauvegarde d'abord l'archive et sa position, ensuite Kafka."""
    if fh is not None:
        fh.flush()

    if dernier_id:
        ecrire_last_event_id(dernier_id)

    if kafka is not None:
        kafka.vider()


def collecter(stop: dict[str, bool]) -> None:
    """Lecture SSE, archivage horaire et publication Kafka facultative."""
    if os.environ.get("GROUPE", "").strip():
        raise RuntimeError("Archive brute interdite sur DataPulse : utiliser ingestion.producer")
    ARCHIVE_ROOT.mkdir(parents=True, exist_ok=True)
    nettoyer_au_demarrage()

    kafka_active = os.environ.get("PUBLIER_KAFKA", "0") == "1"
    kafka = None
    prochaine_connexion_kafka = 0.0

    fh: Any = None
    fichier_courant: Path | None = None
    dernier_id: str | None = None
    derniere_sauvegarde = time.monotonic()

    panne: tuple[datetime, str] | None = None

    publies = 0
    dernier_log = time.monotonic()

    try:
        while not stop["flag"]:
            response = None

            headers = {
                "Accept": "text/event-stream",
                "User-Agent": USER_AGENT,
            }

            last_id = lire_last_event_id()

            if last_id:
                headers["Last-Event-ID"] = last_id
                logger.info("Reprise à partir de Last-Event-ID=%s", last_id)

            try:
                logger.info("Connexion à %s", STREAM_URL)

                response = requests.get(
                    STREAM_URL,
                    stream=True,
                    headers=headers,
                    timeout=REQUEST_TIMEOUT_S,
                )

                response.raise_for_status()

                if panne is not None:
                    journaliser_coupure(
                        panne[0],
                        datetime.now(UTC),
                        panne[1],
                    )
                    panne = None

                client = sseclient.SSEClient(response)

                for msg in client.events():
                    if stop["flag"]:
                        break

                    if not msg.data or msg.data.startswith(":"):
                        continue

                    maintenant = datetime.now(UTC)
                    fichier_voulu = chemin_temporaire(maintenant)

                    # Rotation horaire de l'archive.
                    if fichier_voulu != fichier_courant:
                        if fh is not None:
                            fh.close()

                            sauvegarder_position(
                                None,
                                dernier_id,
                                kafka,
                            )

                            compresser(fichier_courant)

                        fichier_courant = fichier_voulu
                        fh = fichier_courant.open("a", encoding="utf-8")

                        logger.info("Écriture dans %s", fichier_courant)

                    # Priorité absolue : écriture de l'événement brut.
                    fh.write(msg.data.replace("\n", " ") + "\n")

                    if msg.id:
                        dernier_id = msg.id

                    instant = time.monotonic()

                    # Sauvegarde périodique de l'archive.
                    if instant - derniere_sauvegarde >= SAVE_ID_EVERY_S:
                        sauvegarder_position(fh, dernier_id, kafka)
                        derniere_sauvegarde = time.monotonic()

                    # Nouvelle tentative si Kafka était absent au démarrage.
                    if (
                        kafka_active
                        and kafka is None
                        and instant >= prochaine_connexion_kafka
                    ):
                        kafka = preparer_kafka()
                        prochaine_connexion_kafka = (
                            time.monotonic() + PAUSE_KAFKA_S
                        )

                    # Publication facultative depuis la même connexion SSE.
                    if kafka is not None and publier(kafka, msg.data):
                        publies += 1

                    if kafka_active and time.monotonic() - dernier_log >= 60:
                        logger.info(
                            "%d messages soumis à Kafka",
                            publies,
                        )
                        dernier_log = time.monotonic()

            except requests.RequestException as exc:
                logger.warning("Flux interrompu (%s)", exc)

                if panne is None:
                    panne = (datetime.now(UTC), str(exc))

            except Exception as exc:
                logger.exception("Erreur inattendue : %s", exc)

                if panne is None:
                    panne = (datetime.now(UTC), f"inattendue: {exc}")

            finally:
                if response is not None:
                    response.close()

                try:
                    sauvegarder_position(fh, dernier_id, kafka)
                except OSError:
                    logger.exception("Sauvegarde de la position impossible")

            if not stop["flag"]:
                time.sleep(RECONNECT_DELAY_S)

    finally:
        if fh is not None:
            fh.close()

        # La position de l'archive est enregistrée avant la fermeture Kafka.
        if dernier_id:
            ecrire_last_event_id(dernier_id)

        if kafka is not None:
            kafka.fermer()
            logger.info("Producteur Kafka fermé.")

        # Le JSONL restant sera compressé au prochain démarrage.


def main() -> int:
    stop = {"flag": False}

    def _arreter(*_args: Any) -> None:
        logger.info("Signal d'arrêt reçu, fermeture propre…")
        stop["flag"] = True

    signal.signal(signal.SIGTERM, _arreter)
    signal.signal(signal.SIGINT, _arreter)

    collecter(stop)

    logger.info("Collecteur arrêté.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
