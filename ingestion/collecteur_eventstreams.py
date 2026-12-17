"""Collecteur brut du flux Wikimedia EventStreams (issue #42, suite #13).

Écrit les événements `recentchange` bruts en JSONL compressé (gzip),
un fichier par heure :
    archive/recentchange/date=AAAA-MM-JJ/heure=HH.jsonl.gz

L'heure en cours est écrite sans compression dans heure=HH.jsonl ; elle est
compressée au changement d'heure (ou au démarrage si un fichier a été laissé
par une ancienne exécution), pour qu'un arrêt brutal ne produise jamais un
.gz illisible.

Gère :
- la reprise après coupure via l'en-tête Last-Event-ID (persisté sur disque) ;
- le journal des coupures dans archive/recentchange/_coupures.log ;
- l'arrêt propre sur SIGTERM/SIGINT ;
- (optionnel, PUBLIER_KAFKA=1) la publication des mêmes événements dans Kafka,
  filtrés et pseudonymisés, à partir de la MÊME connexion SSE : une seule
  lecture du flux Wikimedia pour l'archivage et pour Kafka.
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

ARCHIVE_ROOT = Path(os.environ.get("ARCHIVE_ROOT", "archive")) / "recentchange"
LAST_EVENT_FILE = ARCHIVE_ROOT / "_last_event_id.txt"
COUPURES_LOG = ARCHIVE_ROOT / "_coupures.log"

logger = get_logger(__name__)


def lire_last_event_id() -> str | None:
    """Lit le dernier Event ID persisté sur disque (pour la reprise)."""
    try:
        return LAST_EVENT_FILE.read_text(encoding="utf-8").strip() or None
    except FileNotFoundError:
        return None


def ecrire_last_event_id(event_id: str) -> None:
    """Persiste le dernier Event ID sur disque (écriture atomique)."""
    LAST_EVENT_FILE.parent.mkdir(parents=True, exist_ok=True)
    temporaire = LAST_EVENT_FILE.with_suffix(".tmp")
    temporaire.write_text(event_id, encoding="utf-8")
    os.replace(temporaire, LAST_EVENT_FILE)


def journaliser_coupure(debut: datetime, fin: datetime, raison: str) -> None:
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
    """Ex: archive/recentchange/date=2026-12-15/heure=16.jsonl.gz"""
    dossier = ARCHIVE_ROOT / f"date={maintenant.strftime('%Y-%m-%d')}"
    dossier.mkdir(parents=True, exist_ok=True)
    return dossier / f"heure={maintenant.strftime('%H')}.jsonl.gz"


def chemin_temporaire(maintenant: datetime) -> Path:
    """Fichier non compressé de l'heure en cours. Ex: .../heure=16.jsonl"""
    return chemin_fichier(maintenant).with_suffix("")


def compresser(temporaire: Path) -> None:
    """Compresse heure=HH.jsonl en heure=HH.jsonl.gz, puis supprime le temporaire."""
    if not temporaire.exists():
        return
    if temporaire.stat().st_size == 0:
        temporaire.unlink()
        return
    cible = temporaire.with_name(temporaire.name + ".gz")
    if cible.exists():
        # Redémarrage dans la même heure : on ajoute un membre gzip au fichier existant.
        with temporaire.open("rb") as source, gzip.open(cible, "ab") as sortie:
            shutil.copyfileobj(source, sortie)
    else:
        partiel = cible.with_name(cible.name + ".part")
        with temporaire.open("rb") as source, gzip.open(partiel, "wb") as sortie:
            shutil.copyfileobj(source, sortie)
        os.replace(partiel, cible)  # le .gz n'apparaît qu'une fois complet
    temporaire.unlink()


def nettoyer_au_demarrage() -> None:
    """Supprime les .part orphelins et compresse les fichiers d'une ancienne exécution."""
    for partiel in ARCHIVE_ROOT.glob("date=*/heure=*.jsonl.gz.part"):
        partiel.unlink()
    for temporaire in sorted(ARCHIVE_ROOT.glob("date=*/heure=*.jsonl")):
        logger.info("Compression du fichier laissé par l'exécution précédente : %s", temporaire)
        compresser(temporaire)


def preparer_kafka() -> tuple[Any, Any] | None:
    """Prépare la publication Kafka si PUBLIER_KAFKA=1 (sinon None : archivage seul).

    Retourne (module ingestion.producer, KafkaProducer). Import tardif : un
    collecteur lancé sans Kafka n'a pas besoin de kafka-python.
    """
    if os.environ.get("PUBLIER_KAFKA", "0") != "1":
        return None
    from common.config import charger_config, sel_pseudonymisation
    from ingestion import producer as pub

    config = charger_config()
    sel_pseudonymisation()
    logger.info("Publication Kafka activée (%s)", config.kafka_bootstrap)
    return pub, pub.construire_producteur(config.kafka_bootstrap)


def publier(kafka: tuple[Any, Any], donnees: str) -> bool:
    """Filtre, nettoie et publie un événement dans Kafka. True si publié."""
    pub, producer = kafka
    try:
        evenement = json.loads(donnees)
    except json.JSONDecodeError:
        logger.warning("Événement JSON invalide : non publié dans Kafka")
        return False
    if evenement.get("wiki") not in pub.WIKIS_SUIVIS:
        return False

    evenement = pub.nettoyer(evenement)
    producer.send(
        pub.TOPIC_RECENTCHANGE,
        key=pub.cle_partition(evenement),
        value=evenement,
    ).add_errback(pub._on_send_error)
    try:
        pub.LAST_SEND_FILE.parent.mkdir(parents=True, exist_ok=True)
        pub.LAST_SEND_FILE.touch()  # utilisé par le healthcheck
    except OSError as exc:
        logger.warning("Impossible de toucher %s : %s", pub.LAST_SEND_FILE, exc)
    return True


def sauvegarder_position(
    fh: Any, dernier_id: str | None, kafka: tuple[Any, Any] | None = None
) -> None:
    """Vide les tampons (fichier ET Kafka) PUIS enregistre l'ID (mieux vaut un doublon qu'un trou)."""
    if fh is not None:
        fh.flush()
    if kafka is not None:
        kafka[1].flush(timeout=10)
    if dernier_id:
        ecrire_last_event_id(dernier_id)


def collecter(stop: dict[str, bool]) -> None:
    """Boucle principale : lecture SSE + écriture JSONL par heure (+ Kafka si activé)."""
    ARCHIVE_ROOT.mkdir(parents=True, exist_ok=True)
    nettoyer_au_demarrage()
    kafka = preparer_kafka()

    fh: Any = None
    fichier_courant: Path | None = None
    dernier_id: str | None = None
    derniere_sauvegarde = time.monotonic()
    panne: tuple[datetime, str] | None = None  # (heure de la panne, raison)
    publies = 0
    dernier_log = time.monotonic()

    try:
        while not stop["flag"]:
            response = None
            headers = {
                "Accept": "text/event-stream",
                "User-Agent": USER_AGENT,
            }
            # Relu à chaque tour : on reprend là où l'on s'est vraiment arrêté.
            last_id = lire_last_event_id()
            if last_id:
                headers["Last-Event-ID"] = last_id
                logger.info("Reprise à partir de Last-Event-ID=%s", last_id)

            try:
                logger.info("Connexion à %s", STREAM_URL)
                response = requests.get(
                    STREAM_URL, stream=True, headers=headers, timeout=REQUEST_TIMEOUT_S
                )
                response.raise_for_status()

                # Reconnexion réussie : on écrit la coupure avec sa vraie durée.
                if panne is not None:
                    journaliser_coupure(panne[0], datetime.now(UTC), panne[1])
                    panne = None

                client = sseclient.SSEClient(response)

                for msg in client.events():
                    if stop["flag"]:
                        break
                    if not msg.data or msg.data.startswith(":"):
                        continue

                    maintenant = datetime.now(UTC)
                    fichier_voulu = chemin_temporaire(maintenant)

                    # Rotation horaire : on compresse l'heure terminée.
                    if fichier_voulu != fichier_courant:
                        if fh is not None:
                            fh.close()
                            sauvegarder_position(None, dernier_id, kafka)
                            compresser(fichier_courant)
                        fichier_courant = fichier_voulu
                        fh = fichier_courant.open("a", encoding="utf-8")
                        logger.info("Écriture dans %s", fichier_courant)

                    fh.write(msg.data.replace("\n", " ") + "\n")  # pas de flush par événement

                    # Même événement, même connexion : publication dans Kafka.
                    if kafka is not None and publier(kafka, msg.data):
                        publies += 1

                    if msg.id:
                        dernier_id = msg.id

                    if time.monotonic() - derniere_sauvegarde >= SAVE_ID_EVERY_S:
                        sauvegarder_position(fh, dernier_id, kafka)
                        derniere_sauvegarde = time.monotonic()

                    if kafka is not None and time.monotonic() - dernier_log >= 60:
                        logger.info("%d messages publiés dans Kafka", publies)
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
        if kafka is not None:
            kafka[1].flush(timeout=10)
            kafka[1].close()
            logger.info("Producteur Kafka fermé.")
        if dernier_id:
            ecrire_last_event_id(dernier_id)
        # Le fichier .jsonl restant sera compressé au prochain démarrage.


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
