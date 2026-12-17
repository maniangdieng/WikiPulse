"""Tests unitaires du producteur Kafka EventStreams (issue #13)."""

from __future__ import annotations

import ingestion.producer as producer_module
from common.pseudonymize import pseudonymiser
from ingestion.producer import (
    cle_partition,
    ecrire_dernier_id,
    lire_dernier_id,
    nettoyer,
)


def test_nettoyer_retire_le_pseudonyme():
    evt = nettoyer({"wiki": "frwiki", "user": "Alice", "comment": "x", "title": "Dakar"})
    assert "user" not in evt and "comment" not in evt
    assert evt["user_hash"] == pseudonymiser("Alice") and len(evt["user_hash"]) == 64


def test_nettoyer_sans_user():
    evt = nettoyer({"wiki": "frwiki", "title": "Dakar"})
    assert evt["user_hash"] is None


def test_cle_partition_wiki():
    assert cle_partition({"wiki": "frwiki", "title": "Dakar"}) == b"frwiki:Dakar"


def test_cle_partition_pages_differentes():
    assert cle_partition(
        {"wiki": "frwiki", "title": "Dakar"}
    ) != cle_partition(
        {"wiki": "frwiki", "title": "Senegal"}
    )


def test_cle_partition_wikis_differents():
    assert cle_partition(
        {"wiki": "frwiki", "title": "Dakar"}
    ) != cle_partition(
        {"wiki": "enwiki", "title": "Dakar"}
    )


def test_cle_partition_sans_titre():
    assert cle_partition({"wiki": "frwiki"}) == b"frwiki:"


def test_lire_dernier_id_sans_fichier(tmp_path, monkeypatch):
    monkeypatch.setattr(producer_module, "LAST_EVENT_ID_FILE", tmp_path / "id.txt")
    assert lire_dernier_id() is None


def test_lire_dernier_id_fichier_vide(tmp_path, monkeypatch):
    fichier = tmp_path / "id.txt"
    fichier.write_text("  \n", encoding="utf-8")
    monkeypatch.setattr(producer_module, "LAST_EVENT_ID_FILE", fichier)
    assert lire_dernier_id() is None


def test_ecrire_puis_lire_dernier_id(tmp_path, monkeypatch):
    monkeypatch.setattr(producer_module, "LAST_EVENT_ID_FILE", tmp_path / "id.txt")
    ecrire_dernier_id('[{"topic":"eqiad.mediawiki.recentchange","partition":0,"offset":42}]')
    assert lire_dernier_id() == (
        '[{"topic":"eqiad.mediawiki.recentchange","partition":0,"offset":42}]'
    )


def test_ecrire_dernier_id_ecrase_la_valeur_precedente(tmp_path, monkeypatch):
    monkeypatch.setattr(producer_module, "LAST_EVENT_ID_FILE", tmp_path / "id.txt")
    ecrire_dernier_id("premier")
    ecrire_dernier_id("second")
    assert lire_dernier_id() == "second"


def test_ecrire_dernier_id_cree_le_dossier_et_ne_laisse_pas_de_tmp(tmp_path, monkeypatch):
    fichier = tmp_path / "sous" / "dossier" / "id.txt"
    monkeypatch.setattr(producer_module, "LAST_EVENT_ID_FILE", fichier)
    ecrire_dernier_id("abc")
    assert fichier.read_text(encoding="utf-8") == "abc"
    assert not fichier.with_suffix(".tmp").exists()
