"""Tests unitaires pour ingestion/pageviews.py (issue #11)."""

from __future__ import annotations

import gzip
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from ingestion.pageviews import (
    creer_dossier_hdfs,
    deposer_hdfs,
    heures_journee,
    ingerer_periode,
    nom_fichier,
    url_fichier,
    url_webhdfs,
    verifier_gzip,
)


def test_url_fichier_premiere_heure():
    assert (
        url_fichier(date(2026, 11, 1), 1)
        == "https://dumps.wikimedia.org/other/pageviews/2026/2026-11/pageviews-20261101-010000.gz"
    )


def test_url_fichier_derniere_heure():
    assert (
        url_fichier(date(2026, 11, 2), 0)
        == "https://dumps.wikimedia.org/other/pageviews/2026/2026-11/pageviews-20261102-000000.gz"
    )


def test_nom_fichier():
    assert (
        nom_fichier(date(2026, 11, 1), 5)
        == "pageviews-20261101-050000.gz"
    )


def test_heures_journee():
    jour = date(2026, 11, 1)
    heures = list(heures_journee(jour))

    assert len(heures) == 24
    assert len(set(heures)) == 24
    assert heures[:23] == [(jour, h) for h in range(1, 24)]
    assert heures[-1] == (date(2026, 11, 2), 0)


def test_heures_changement_mois():
    heures = list(heures_journee(date(2026, 11, 30)))

    assert len(heures) == 24
    assert heures[-1] == (date(2026, 12, 1), 0)


def test_heures_changement_annee():
    heures = list(heures_journee(date(2026, 12, 31)))

    assert heures[-1] == (date(2027, 1, 1), 0)


def test_verifier_gzip_valide(tmp_path: Path):
    fichier = tmp_path / "valide.gz"

    with gzip.open(fichier, "wb") as f:
        f.write(b"bonjour wikipulse\n" * 3)

    assert verifier_gzip(fichier) == 3


def test_verifier_gzip_tronque(tmp_path: Path):
    fichier = tmp_path / "tronque.gz"

    with gzip.open(fichier, "wb") as f:
        f.write(b"bonjour wikipulse\n" * 1000)

    contenu = fichier.read_bytes()
    fichier.write_bytes(contenu[:-5])

    with pytest.raises((EOFError, gzip.BadGzipFile, OSError)):
        verifier_gzip(fichier)


def test_verifier_gzip_vide(tmp_path: Path):
    fichier = tmp_path / "vide.gz"

    with gzip.open(fichier, "wb"):
        pass

    with pytest.raises(ValueError, match="vide"):
        verifier_gzip(fichier)


def test_url_webhdfs(monkeypatch):
    monkeypatch.setenv("WEBHDFS_URL", "http://namenode:9870")

    assert (
        url_webhdfs("/datalake/bronze/pageviews")
        == "http://namenode:9870/webhdfs/v1/datalake/bronze/pageviews"
    )


def test_creer_dossier_hdfs(monkeypatch):
    monkeypatch.setenv("HADOOP_USER_NAME", "wikipulse")

    reponse = Mock()
    reponse.json.return_value = {"boolean": True}

    with patch(
        "ingestion.pageviews.requests.put",
        return_value=reponse,
    ) as mock_put:
        creer_dossier_hdfs("/datalake/bronze/pageviews/date=2026-11-01")

    assert mock_put.call_args.kwargs["params"] == {
        "op": "MKDIRS",
        "user.name": "wikipulse",
    }


def test_creer_dossier_hdfs_echec():
    reponse = Mock()
    reponse.json.return_value = {"boolean": False}

    with patch(
        "ingestion.pageviews.requests.put",
        return_value=reponse,
    ):
        with pytest.raises(RuntimeError, match="Impossible"):
            creer_dossier_hdfs("/datalake/bronze/pageviews")


def test_deposer_hdfs(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("HADOOP_USER_NAME", "wikipulse")

    fichier = tmp_path / "pageviews.gz"
    fichier.write_bytes(b"contenu")

    redirection = Mock()
    redirection.status_code = 307
    redirection.headers = {
        "Location": "http://datanode:9864/webhdfs/v1/pageviews.gz"
    }

    creation = Mock()
    creation.status_code = 201

    statut = Mock()
    statut.json.return_value = {
        "FileStatus": {"length": fichier.stat().st_size}
    }

    with (
        patch(
            "ingestion.pageviews.requests.put",
            side_effect=[redirection, creation],
        ) as mock_put,
        patch(
            "ingestion.pageviews.requests.get",
            return_value=statut,
        ) as mock_get,
    ):
        deposer_hdfs(fichier, "/datalake/bronze/pageviews/pageviews.gz")

    assert mock_put.call_count == 2

    premiere = mock_put.call_args_list[0]

    assert premiere.kwargs["params"] == {
        "op": "CREATE",
        "overwrite": "true",
        "user.name": "wikipulse",
    }

    assert premiere.kwargs["allow_redirects"] is False

    seconde = mock_put.call_args_list[1]

    assert seconde.args[0] == redirection.headers["Location"]

    assert mock_get.call_args.kwargs["params"]["op"] == "GETFILESTATUS"


def test_deposer_hdfs_taille_incorrecte(tmp_path: Path):
    fichier = tmp_path / "pageviews.gz"
    fichier.write_bytes(b"contenu")

    redirection = Mock()
    redirection.status_code = 307
    redirection.headers = {
        "Location": "http://datanode:9864/webhdfs/v1/pageviews.gz"
    }

    creation = Mock()
    creation.status_code = 201

    statut = Mock()
    statut.json.return_value = {
        "FileStatus": {"length": 1}
    }

    with (
        patch(
            "ingestion.pageviews.requests.put",
            side_effect=[redirection, creation],
        ),
        patch(
            "ingestion.pageviews.requests.get",
            return_value=statut,
        ),
    ):
        with pytest.raises(RuntimeError, match="Taille HDFS incorrecte"):
            deposer_hdfs(fichier, "/datalake/bronze/pageviews/pageviews.gz")


def test_ingerer_periode():
    with patch("ingestion.pageviews.ingerer_date") as mock_ingerer:
        ingerer_periode(date(2026, 11, 1), date(2026, 11, 3))

    assert mock_ingerer.call_count == 3

    assert [appel.args[0] for appel in mock_ingerer.call_args_list] == [
        date(2026, 11, 1),
        date(2026, 11, 2),
        date(2026, 11, 3),
    ]


def test_ingerer_periode_invalide():
    with pytest.raises(ValueError):
        ingerer_periode(date(2026, 11, 3), date(2026, 11, 1))
