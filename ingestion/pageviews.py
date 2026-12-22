"""Ingestion batch des pageviews Wikimedia vers HDFS bronze (issue #11).

Télécharge les 24 fichiers horaires couvrant chaque journée UTC.
Vérifie leur taille et leur intégrité gzip avant le dépôt via WebHDFS.
Une relance réécrit les mêmes fichiers sans créer de doublons.
"""

from __future__ import annotations

import argparse
import gzip
import tempfile
import time
import zlib
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import quote

import requests

from common.config import charger_config
from common.logs import get_logger

USER_AGENT = "WikiPulse/1.0 (https://github.com/maniangdieng/WikiPulse)"
BASE_URL = "https://dumps.wikimedia.org/other/pageviews"
RETRIES = 3
TIMEOUT_S = 60

logger = get_logger(__name__)


def nom_fichier(jour: date, heure: int) -> str:
    """Nom du fichier horaire."""
    return f"pageviews-{jour.strftime('%Y%m%d')}-{heure:02d}0000.gz"


def url_fichier(jour: date, heure: int) -> str:
    """URL Wikimedia du fichier horaire."""
    annee = jour.strftime("%Y")
    mois = jour.strftime("%Y-%m")
    return f"{BASE_URL}/{annee}/{mois}/{nom_fichier(jour, heure)}"


def heures_journee(jour: date):
    """Les 24 fichiers couvrant la journée UTC demandée."""
    for heure in range(1, 24):
        yield jour, heure

    yield jour + timedelta(days=1), 0


def verifier_gzip(chemin: Path) -> int:
    """Vérifie intégralement le gzip et compte ses lignes."""
    nombre_lignes = 0

    with gzip.open(chemin, "rb") as fichier:
        for _ in fichier:
            nombre_lignes += 1

    if nombre_lignes == 0:
        raise ValueError(f"Fichier gzip vide : {chemin.name}")

    return nombre_lignes


def telecharger_fichier(url: str, destination: Path) -> int:
    """Télécharge et vérifie un fichier, avec trois tentatives."""
    for tentative in range(1, RETRIES + 1):
        try:
            logger.info(
                "Téléchargement %s (tentative %d/%d)",
                url,
                tentative,
                RETRIES,
            )

            with requests.get(
                url,
                headers={
                    "User-Agent": USER_AGENT,
                    "Accept-Encoding": "identity",
                },
                stream=True,
                timeout=TIMEOUT_S,
            ) as reponse:
                reponse.raise_for_status()

                taille_attendue = reponse.headers.get("Content-Length")

                with destination.open("wb") as fichier:
                    for bloc in reponse.iter_content(chunk_size=1 << 20):
                        if bloc:
                            fichier.write(bloc)

            taille_obtenue = destination.stat().st_size

            if taille_attendue is not None:
                if taille_obtenue != int(taille_attendue):
                    raise ValueError(
                        f"Taille incorrecte pour {destination.name} : "
                        f"{taille_obtenue} != {taille_attendue}"
                    )
            else:
                logger.warning(
                    "Content-Length absent pour %s",
                    destination.name,
                )

            return verifier_gzip(destination)

        except (
            requests.RequestException,
            OSError,
            EOFError,
            ValueError,
            zlib.error,
        ) as exc:
            destination.unlink(missing_ok=True)

            logger.warning("Échec du téléchargement : %s", exc)

            if tentative == RETRIES:
                raise

            time.sleep(5)

    raise RuntimeError("Téléchargement impossible")


def url_webhdfs(chemin: str) -> str:
    """Construit une URL WebHDFS depuis la configuration partagée."""
    config = charger_config()
    base = config.webhdfs_url.rstrip("/")

    return f"{base}/webhdfs/v1/{quote(chemin.lstrip('/'), safe='/')}"


def utilisateur_hdfs() -> str:
    """Utilisateur HDFS défini dans la configuration partagée."""
    return charger_config().hadoop_user_name


def creer_dossier_hdfs(chemin: str) -> None:
    """Crée le dossier de partition avec WebHDFS."""
    reponse = requests.put(
        url_webhdfs(chemin),
        params={
            "op": "MKDIRS",
            "user.name": utilisateur_hdfs(),
        },
        timeout=TIMEOUT_S,
    )

    reponse.raise_for_status()

    if not reponse.json().get("boolean"):
        raise RuntimeError(
            f"Impossible de créer le dossier HDFS : {chemin}"
        )


def deposer_hdfs(source: Path, destination_hdfs: str) -> None:
    """Dépose un fichier via WebHDFS avec écrasement."""
    reponse = requests.put(
        url_webhdfs(destination_hdfs),
        params={
            "op": "CREATE",
            "overwrite": "true",
            "user.name": utilisateur_hdfs(),
        },
        allow_redirects=False,
        timeout=TIMEOUT_S,
    )

    reponse.raise_for_status()

    if reponse.status_code != 307:
        raise RuntimeError(
            f"Redirection WebHDFS inattendue : {reponse.status_code}"
        )

    url_datanode = reponse.headers["Location"]

    with source.open("rb") as fichier:
        resultat = requests.put(
            url_datanode,
            data=fichier,
            headers={"Content-Type": "application/octet-stream"},
            timeout=TIMEOUT_S,
        )

    resultat.raise_for_status()

    if resultat.status_code != 201:
        raise RuntimeError(
            f"Échec du dépôt HDFS : {resultat.status_code}"
        )

    statut = requests.get(
        url_webhdfs(destination_hdfs),
        params={
            "op": "GETFILESTATUS",
            "user.name": utilisateur_hdfs(),
        },
        timeout=TIMEOUT_S,
    )

    statut.raise_for_status()

    taille_hdfs = statut.json()["FileStatus"]["length"]

    if taille_hdfs != source.stat().st_size:
        raise RuntimeError(
            f"Taille HDFS incorrecte : {destination_hdfs}"
        )

    logger.info("Déposé dans HDFS : %s", destination_hdfs)


def ingerer_date(jour: date) -> None:
    """Ingère les 24 fichiers couvrant une journée."""
    config = charger_config()
    dossier_bronze = config.chemin_bronze("pageviews", jour)

    creer_dossier_hdfs(dossier_bronze)

    total_octets = 0
    total_lignes = 0
    total_fichiers = 0

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)

        for date_fichier, heure in heures_journee(jour):
            nom = nom_fichier(date_fichier, heure)
            url = url_fichier(date_fichier, heure)
            destination = tmp_path / nom

            nombre_lignes = telecharger_fichier(url, destination)
            taille = destination.stat().st_size

            deposer_hdfs(
                destination,
                f"{dossier_bronze}/{nom}",
            )

            total_octets += taille
            total_lignes += nombre_lignes
            total_fichiers += 1

            destination.unlink()

    logger.info(
        "Ingestion terminée pour %s : %d fichiers, "
        "%.3f Go compressés, %d lignes",
        jour,
        total_fichiers,
        total_octets / 1_000_000_000,
        total_lignes,
    )


def ingerer_periode(debut: date, fin: date) -> None:
    """Ingère toutes les journées de la période inclusive."""
    if debut > fin:
        raise ValueError(
            "La date de début doit précéder la date de fin"
        )

    jour = debut

    while jour <= fin:
        ingerer_date(jour)
        jour += timedelta(days=1)


def main() -> int:
    """Point d'entrée de l'ingestion batch."""
    parser = argparse.ArgumentParser(
        description="Ingestion batch des pageviews Wikimedia"
    )

    groupe = parser.add_mutually_exclusive_group(required=True)

    groupe.add_argument("--date", type=date.fromisoformat)
    groupe.add_argument("--debut", type=date.fromisoformat)

    parser.add_argument("--fin", type=date.fromisoformat)

    args = parser.parse_args()

    if args.date is not None:
        if args.fin is not None:
            parser.error("--fin est incompatible avec --date")

        ingerer_date(args.date)

    else:
        if args.fin is None:
            parser.error("--debut nécessite --fin")

        if args.debut > args.fin:
            parser.error("--debut doit précéder ou égaler --fin")

        ingerer_periode(args.debut, args.fin)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
