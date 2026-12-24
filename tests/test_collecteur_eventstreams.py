"""Tests de la publication Kafka facultative du collecteur (#13, #42)."""

import json
from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError, KafkaException

import ingestion.collecteur_eventstreams as collecteur
import ingestion.producer as pub

ERREUR = KafkaException(KafkaError(KafkaError._TIMED_OUT))

EVENEMENT = json.dumps(
    {"wiki": "frwiki", "title": "Dakar", "user": "Exemple"}
)


class ProducteurEnPanne:
    """Simule un producteur Kafka indisponible."""

    def __init__(self):
        self.appels = 0

    def produce(self, *args, **kwargs):
        self.appels += 1
        raise ERREUR

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        raise ERREUR


def test_kafka_en_panne_ne_leve_pas_et_met_en_pause(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(
        pub, "LAST_SEND_FILE", tmp_path / "_last_send.txt"
    )

    producteur = ProducteurEnPanne()
    kafka = collecteur.PublicationKafka(pub, producteur)

    assert kafka.publier(EVENEMENT) is False
    assert kafka.publier(EVENEMENT) is False
    assert producteur.appels == 1


def test_wiki_non_suivi_non_publie():
    producteur = ProducteurEnPanne()
    kafka = collecteur.PublicationKafka(pub, producteur)

    assert kafka.publier(
        json.dumps({"wiki": "commonswiki"})
    ) is False

    assert producteur.appels == 0


def test_json_invalide_non_publie():
    producteur = ProducteurEnPanne()
    kafka = collecteur.PublicationKafka(pub, producteur)

    assert kafka.publier("JSON invalide") is False
    assert producteur.appels == 0


def test_json_non_objet_non_publie():
    producteur = ProducteurEnPanne()
    kafka = collecteur.PublicationKafka(pub, producteur)

    assert kafka.publier("[]") is False
    assert producteur.appels == 0


def test_flush_en_panne_ne_leve_pas():
    kafka = collecteur.PublicationKafka(
        pub, ProducteurEnPanne()
    )

    kafka.vider()

    assert kafka.reprise > collecteur.time.monotonic()


def test_fermeture_en_panne_ne_leve_pas():
    kafka = collecteur.PublicationKafka(
        pub, ProducteurEnPanne()
    )

    kafka.fermer()


def test_reprise_apres_la_pause(tmp_path, monkeypatch):
    monkeypatch.setattr(
        pub, "LAST_SEND_FILE", tmp_path / "_last_send.txt"
    )

    producteur = Mock()
    producteur.produce.side_effect = [
        ERREUR,
        None,
    ]

    instant = [100.0]

    monkeypatch.setattr(
        collecteur.time, "monotonic", lambda: instant[0]
    )

    kafka = collecteur.PublicationKafka(pub, producteur)

    assert kafka.publier(EVENEMENT) is False

    instant[0] = 130.0
    assert kafka.publier(EVENEMENT) is False
    assert producteur.produce.call_count == 1

    instant[0] = 161.0
    assert kafka.publier(EVENEMENT) is True
    assert producteur.produce.call_count == 2
    # Le fichier est actualisé par la confirmation, pas par produce().
    assert not pub.LAST_SEND_FILE.exists()
    producteur.produce.call_args.kwargs["callback"](None, None)
    assert pub.LAST_SEND_FILE.exists()


def test_position_sauvegardee_malgre_panne_kafka(
    tmp_path, monkeypatch
):
    fichier_id = tmp_path / "_last_event_id.txt"

    monkeypatch.setattr(
        collecteur, "LAST_EVENT_FILE", fichier_id
    )

    kafka = collecteur.PublicationKafka(
        pub, ProducteurEnPanne()
    )

    with (tmp_path / "archive.jsonl").open(
        "w", encoding="utf-8"
    ) as fh:
        fh.write(EVENEMENT + "\n")
        collecteur.sauvegarder_position(fh, "event-42", kafka)

        assert fichier_id.read_text(
            encoding="utf-8"
        ) == "event-42"

        assert (tmp_path / "archive.jsonl").stat().st_size > 0


def test_archive_interdite_sur_serveur(tmp_path, monkeypatch):
    monkeypatch.setenv("GROUPE", "g3")
    racine = tmp_path / "archive"
    monkeypatch.setattr(collecteur, "ARCHIVE_ROOT", racine)
    with pytest.raises(RuntimeError, match="Archive brute interdite"):
        collecteur.collecter({"flag": False})
    assert not racine.exists()
