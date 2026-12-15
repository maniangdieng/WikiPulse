"""Collecteur brut du flux Wikimedia EventStreams (issue #42).

Écrit les événements `recentchange` bruts en JSONL compressé (gzip),
un fichier par heure :
    archive/recentchange/date=AAAA-MM-JJ/heure=HH.jsonl.gz

Gère :
- la reprise après coupure via l'en-tête Last-Event-ID (persisté sur disque) ;
- le journal des coupures dans archive/recentchange/_coupures.log ;
- l'arrêt propre sur SIGTERM/SIGINT.
"""

from __future__ import annotations

import gzip
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
import sseclient

from common.logs import get_logger

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
RECONNECT_DELAY_S = 5
REQUEST_TIMEOUT_S = 60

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
    """Persiste le dernier Event ID sur disque."""
    LAST_EVENT_FILE.parent.mkdir(parents=True, exist_ok=True)
    LAST_EVENT_FILE.write_text(event_id, encoding="utf-8")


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


def collecter(stop: dict[str, bool]) -> None:
    """Boucle principale : lecture SSE + écriture JSONL compressé par heure."""
    headers = {
        "Accept": "text/event-stream",
        "User-Agent": "WikiPulse/1.0 (projet M2)",
    }
    last_id = lire_last_event_id()
    if last_id:
        headers["Last-Event-ID"] = last_id
        logger.info("Reprise à partir de Last-Event-ID=%s", last_id)

    while not stop["flag"]:
        response = None
        fh = None
        fichier_courant: Path | None = None
        debut_coupure = datetime.now(timezone.utc)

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

                # Mise à jour du Last-Event-ID (reprise après coupure)
                if msg.id:
                    ecrire_last_event_id(msg.id)

                maintenant = datetime.now(timezone.utc)
                fichier_voulu = chemin_fichier(maintenant)

                # Rotation horaire
                if fichier_voulu != fichier_courant:
                    if fh is not None:
                        fh.close()
                    fichier_courant = fichier_voulu
                    fh = gzip.open(fichier_courant, "at", encoding="utf-8")
                    logger.info("Écriture dans %s", fichier_courant)

                fh.write(msg.data.replace("\n", " ") + "\n")
                fh.flush()

        except requests.RequestException as exc:
            logger.warning("Flux interrompu (%s)", exc)
            journaliser_coupure(debut_coupure, datetime.now(timezone.utc), str(exc))
        except Exception as exc:
            logger.exception("Erreur inattendue : %s", exc)
            journaliser_coupure(debut_coupure, datetime.now(timezone.utc), f"inattendue: {exc}")
        finally:
            if fh is not None:
                fh.close()
            if response is not None:
                response.close()

        if not stop["flag"]:
            time.sleep(RECONNECT_DELAY_S)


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
