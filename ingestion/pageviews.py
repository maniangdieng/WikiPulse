"""Ingestion batch des pageviews Wikimedia vers HDFS bronze (issue #11).

Télécharge les 24 fichiers horaires `pageviews-AAAAMMJJ-HH0000.gz` d'une date
depuis dumps.wikimedia.org, vérifie leur intégrité (taille + gzip, et MD5 si
disponible), puis les dépose sans transformation dans HDFS :
    /datalake/bronze/pageviews/date=AAAA-MM-JJ/

Idempotent : relancer la même date réécrit la partition (hdfs dfs -put -f).
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import subprocess
import sys
import tempfile
import time
from datetime import date, datetime
from pathlib import Path

import requests

from common.config import charger_config
from common.logs import get_logger

USER_AGENT = "WikiPulse/1.0 (https://github.com/maniangdieng/WikiPulse)"
BASE_URL = "https://dumps.wikimedia.org/other/pageviews"
RETRIES = 3
TIMEOUT_S = 60

logger = get_logger(__name__)


def url_md5(jour: date) -> str:
    """URL du fichier md5sums pour une date donnée."""
    annee = jour.strftime("%Y")
    mois = jour.strftime("%Y-%m")
    return f"{BASE_URL}/{annee}/{mois}/md5sums"


def url_fichier(jour: date, heure: int) -> str:
    """URL d'un fichier horaire pageviews pour une date et une heure données."""
    annee = jour.strftime("%Y")
    mois = jour.strftime("%Y-%m")
    stamp = jour.strftime("%Y%m%d")
    return f"{BASE_URL}/{annee}/{mois}/pageviews-{stamp}-{heure:02d}0000.gz"


def nom_fichier(jour: date, heure: int) -> str:
    """Nom local du fichier horaire (sans chemin)."""
    return f"pageviews-{jour.strftime('%Y%m%d')}-{heure:02d}0000.gz"


def telecharger_md5(jour: date) -> dict[str, str]:
    """Télécharge le fichier md5sums si disponible ; renvoie {} si 404."""
    url = url_md5(jour)
    logger.info("Téléchargement de %s", url)
    reponse = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=TIMEOUT_S)
    if reponse.status_code == 404:
        logger.info("Pas de fichier md5sums pour %s, vérification par taille et gzip", jour)
        return {}
    reponse.raise_for_status()
    resultat: dict[str, str] = {}
    for ligne in reponse.text.splitlines():
        ligne = ligne.strip()
        if not ligne:
            continue
        parties = ligne.split()
        if len(parties) >= 2:
            resultat[parties[-1]] = parties[0]
    return resultat


def md5_fichier(chemin: Path) -> str:
    """Calcule le MD5 d'un fichier local."""
    h = hashlib.md5()
    with chemin.open("rb") as f:
        for bloc in iter(lambda: f.read(1 << 20), b""):
            h.update(bloc)
    return h.hexdigest()


def verifier_gzip(chemin: Path) -> None:
    """Vérifie qu'un fichier .gz est lisible en entier (détecte troncature)."""
    with gzip.open(chemin, "rb") as f:
        for _ in iter(lambda: f.read(1 << 20), b""):
            pass


def telecharger_fichier(url: str, destination: Path, md5_attendu: str | None) -> None:
    """Télécharge avec vérification taille + gzip (+ MD5 si fourni), reprise en cas d'échec."""
    for tentative in range(1, RETRIES + 1):
        try:
            logger.info("Téléchargement %s (tentative %d/%d)", url, tentative, RETRIES)
            with requests.get(url, headers={"User-Agent": USER_AGENT}, stream=True, timeout=TIMEOUT_S) as r:
                r.raise_for_status()
                taille_attendue = r.headers.get("Content-Length")
                with destination.open("wb") as f:
                    for bloc in r.iter_content(chunk_size=1 << 20):
                        if bloc:
                            f.write(bloc)
            if taille_attendue is not None:
                taille_obtenue = destination.stat().st_size
                if taille_obtenue != int(taille_attendue):
                    raise ValueError(
                        f"Taille incorrecte pour {destination.name} : {taille_obtenue} != {taille_attendue}"
                    )
            verifier_gzip(destination)
            if md5_attendu is not None:
                obtenu = md5_fichier(destination)
                if obtenu != md5_attendu:
                    raise ValueError(f"MD5 incorrect pour {destination.name} : {obtenu} != {md5_attendu}")
            return
        except Exception as exc:
            logger.warning("Échec (%s), nouvelle tentative dans 5 s", exc)
            if destination.exists():
                destination.unlink()
            if tentative == RETRIES:
                raise
            time.sleep(5)


def deposer_hdfs(source: Path, destination_hdfs: str) -> None:
    """Dépose un fichier dans HDFS via `hdfs dfs -put -f` (idempotent)."""
    commande = ["hdfs", "dfs", "-put", "-f", str(source), destination_hdfs]
    logger.info("Dépôt HDFS : %s", " ".join(commande))
    subprocess.run(commande, check=True)


def ingerer_date(jour: date) -> None:
    """Télécharge et dépose les 24 fichiers horaires d'une date dans HDFS bronze."""
    config = charger_config()
    dossier_bronze = config.chemin_bronze("pageviews", jour)
    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", dossier_bronze], check=True)

    md5s = telecharger_md5(jour)

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        for heure in range(24):
            nom = nom_fichier(jour, heure)
            url = url_fichier(jour, heure)
            md5_attendu = md5s.get(nom)
            destination = tmp_path / nom
            telecharger_fichier(url, destination, md5_attendu)
            deposer_hdfs(destination, f"{dossier_bronze}/{nom}")
            logger.info("Déposé : %s", nom)

    logger.info("Ingestion terminée pour %s (%d fichiers)", jour, 24)


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingestion batch des pageviews Wikimedia")
    parser.add_argument("--date", required=True, help="Date au format AAAA-MM-JJ")
    args = parser.parse_args()
    try:
        jour = datetime.strptime(args.date, "%Y-%m-%d").date()
    except ValueError:
        logger.error("Date invalide : %s (attendu AAAA-MM-JJ)", args.date)
        return 2
    ingerer_date(jour)
    return 0


if __name__ == "__main__":
    sys.exit(main())
