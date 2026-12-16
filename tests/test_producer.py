"""Tests unitaires pour ingestion/producer.py (issue #13)."""

from __future__ import annotations

from common.pseudonymize import pseudonymiser
from ingestion.producer import cle_partition, nettoyer


def test_nettoyer_retire_le_pseudonyme():
    evt = nettoyer({"wiki": "frwiki", "user": "Alice", "comment": "x", "title": "Dakar"})
    assert "user" not in evt and "comment" not in evt
    assert evt["user_hash"] == pseudonymiser("Alice") and len(evt["user_hash"]) == 64


def test_nettoyer_sans_user():
    evt = nettoyer({"wiki": "frwiki", "title": "Dakar"})
    assert evt["user_hash"] is None


def test_cle_partition_wiki():
    assert cle_partition({"wiki": "frwiki"}) == b"frwiki"
