"""Tests unitaires du producteur Kafka EventStreams (#13, #96)."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, Mock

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

def test_configuration_confluent(monkeypatch):
    constructeur = Mock()
    monkeypatch.setattr(producer_module, "Producer", constructeur)
    producer_module.construire_producteur("kafka:9092")
    options = constructeur.call_args.args[0]
    assert options["bootstrap.servers"] == "kafka:9092"
    assert options["enable.idempotence"] is True
    assert options["acks"] == "all"
    assert options["queue.buffering.max.kbytes"] == 8192


def test_publication_confluent(monkeypatch):
    monkeypatch.setattr(producer_module, "TOPIC_RECENTCHANGE", "g3.events")
    kafka = Mock()
    callback = Mock()
    evenement = nettoyer({"wiki": "frwiki", "title": "Dakar", "user": "Exemple"})
    producer_module.publier_evenement(kafka, evenement, callback)
    args, kwargs = kafka.produce.call_args
    assert args == ("g3.events",)
    assert kwargs["key"] == b"frwiki:Dakar"
    assert "user" not in json.loads(kwargs["value"])
    assert json.loads(kwargs["value"])["user_hash"] == pseudonymiser("Exemple")
    assert kwargs["callback"] is callback
    kafka.poll.assert_called_once_with(0)


def test_lire_evenements_sse():
    response = Mock()
    response.iter_lines.return_value = [
        b":keepalive", b"id: 42", b"data: premiere", b"data: seconde", b"",
        b"id: 43", b"data: incomplet",
    ]
    assert list(producer_module.lire_evenements(response)) == [("premiere\nseconde", "42")]


def test_position_non_avancee_si_flush_incomplet(tmp_path, monkeypatch):
    fichier = tmp_path / "id.txt"
    monkeypatch.setattr(producer_module, "LAST_EVENT_ID_FILE", fichier)
    kafka = Mock()
    kafka.flush.return_value = 1
    livraison = producer_module.Livraison(persister=True)
    assert not producer_module.sauvegarder_position(kafka, "42", livraison)
    assert not fichier.exists()


def test_position_non_avancee_si_livraison_echouee(tmp_path, monkeypatch):
    fichier = tmp_path / "id.txt"
    monkeypatch.setattr(producer_module, "LAST_EVENT_ID_FILE", fichier)
    kafka = Mock()
    kafka.flush.return_value = 0
    livraison = producer_module.Livraison(persister=True)
    livraison.confirmer("erreur", None)
    assert not producer_module.sauvegarder_position(kafka, "42", livraison)
    assert not fichier.exists()


def test_serveur_sans_ecriture_disque(tmp_path, monkeypatch):
    dossier = tmp_path / "archive"
    monkeypatch.setattr(producer_module, "LAST_SEND_FILE", dossier / "_last_send.txt")
    monkeypatch.setattr(producer_module, "LAST_EVENT_ID_FILE", dossier / "_id.txt")
    kafka = Mock()
    kafka.flush.return_value = 0
    livraison = producer_module.Livraison(persister=False)
    livraison.confirmer(None, None)
    assert producer_module.sauvegarder_position(kafka, "42", livraison)
    assert livraison.confirmes == 1
    assert not dossier.exists()


def test_collecte_datapulse_ne_cree_pas_archive(tmp_path, monkeypatch):
    monkeypatch.setenv("GROUPE", "g3")
    monkeypatch.setattr(producer_module, "TOPIC_RECENTCHANGE", "g3.events")
    dossier = tmp_path / "archive"
    monkeypatch.setattr(producer_module, "LAST_SEND_FILE", dossier / "_last_send.txt")
    monkeypatch.setattr(producer_module, "LAST_EVENT_ID_FILE", dossier / "_id.txt")
    stop = {"flag": False}

    def lignes():
        yield b"id: 42"
        yield b'data: {"wiki":"frwiki","title":"Dakar","user":"Exemple"}'
        yield b""
        stop["flag"] = True

    response = MagicMock()
    response.__enter__.return_value = response
    response.iter_lines.side_effect = lignes
    monkeypatch.setattr(producer_module.requests, "get", Mock(return_value=response))
    kafka = Mock()
    kafka.flush.return_value = 0
    kafka.produce.side_effect = lambda *args, **kwargs: kwargs["callback"](None, None)

    producer_module.collecter(kafka, stop)

    assert kafka.produce.call_args.args == ("g3.events",)
    assert "user" not in json.loads(kafka.produce.call_args.kwargs["value"])
    assert not dossier.exists()
