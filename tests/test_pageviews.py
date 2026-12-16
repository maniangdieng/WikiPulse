"""Tests unitaires pour ingestion/pageviews.py (issue #11)."""

from __future__ import annotations

import hashlib
from datetime import date
from pathlib import Path

from ingestion.pageviews import (
    md5_fichier,
    nom_fichier,
    url_fichier,
    url_md5,
)


def test_url_fichier_premiere_heure():
    assert (
        url_fichier(date(2026, 11, 1), 0)
        == "https://dumps.wikimedia.org/other/pageviews/2026/2026-11/pageviews-20261101-000000.gz"
    )


def test_url_fichier_derniere_heure():
    assert (
        url_fichier(date(2026, 11, 1), 23)
        == "https://dumps.wikimedia.org/other/pageviews/2026/2026-11/pageviews-20261101-230000.gz"
    )


def test_url_md5():
    assert url_md5(date(2026, 11, 1)) == "https://dumps.wikimedia.org/other/pageviews/2026/2026-11/md5sums"


def test_nom_fichier():
    assert nom_fichier(date(2026, 11, 1), 5) == "pageviews-20261101-050000.gz"


def test_md5_fichier(tmp_path: Path):
    contenu = b"bonjour wikipulse\n"
    fichier = tmp_path / "exemple.gz"
    fichier.write_bytes(contenu)
    attendu = hashlib.md5(contenu).hexdigest()
    assert md5_fichier(fichier) == attendu
