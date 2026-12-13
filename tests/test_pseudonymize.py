"""Tests de la pseudonymisation du champ user (conventions §6)."""

import pytest

from common.pseudonymize import pseudonymiser


def test_valeur_de_reference(monkeypatch):
    # Calculée hors Python : printf %s 'Exemple é' | openssl dgst -sha256 -hmac cle-de-test
    monkeypatch.setenv("PSEUDO_SALT", "cle-de-test")
    assert pseudonymiser("Exemple é") == "f5f01fc48f8966d8c218ae6ad1903d8e2c6428324e5fd2e22800976a63a96852"


def test_cle_differente_hash_different(monkeypatch):
    monkeypatch.setenv("PSEUDO_SALT", "cle-1")
    premier = pseudonymiser("192.0.2.1")
    monkeypatch.setenv("PSEUDO_SALT", "cle-2")
    assert pseudonymiser("192.0.2.1") != premier


def test_user_absent(monkeypatch):
    monkeypatch.setenv("PSEUDO_SALT", "cle-de-test")
    assert pseudonymiser(None) is None


def test_cle_absente_refusee(monkeypatch):
    monkeypatch.delenv("PSEUDO_SALT", raising=False)
    with pytest.raises(RuntimeError):
        pseudonymiser("Exemple")
