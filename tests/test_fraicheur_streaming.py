"""Tests du contrôle de fraîcheur du streaming (issue #27)."""

from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import pytest
import requests

from common.fraicheur_streaming import (
    dernier_horodatage,
    verifier_fraicheur,
)

MAINTENANT = datetime(2026, 11, 15, 12, 0, tzinfo=UTC)


def test_streaming_frais():
    dernier = MAINTENANT - timedelta(minutes=2)

    assert verifier_fraicheur(dernier, MAINTENANT) == 2


def test_streaming_en_retard():
    dernier = MAINTENANT - timedelta(minutes=7)

    with pytest.raises(RuntimeError, match="streaming en retard"):
        verifier_fraicheur(dernier, MAINTENANT)


def test_seuil_exact():
    dernier = MAINTENANT - timedelta(minutes=5)

    with pytest.raises(RuntimeError, match="streaming en retard"):
        verifier_fraicheur(dernier, MAINTENANT)


def test_horodatage_futur():
    dernier = MAINTENANT + timedelta(minutes=1)

    with pytest.raises(RuntimeError, match="futur"):
        verifier_fraicheur(dernier, MAINTENANT)


def test_streaming_sans_retard():
    assert verifier_fraicheur(MAINTENANT, MAINTENANT) == 0


@patch("common.fraicheur_streaming.requests.post")
def test_document_elasticsearch(mock_post, monkeypatch):
    monkeypatch.setenv("ELASTIC_PASSWORD", "test")

    reponse = Mock()
    reponse.json.return_value = {
        "hits": {
            "hits": [
                {
                    "_source": {
                        "fenetre_debut": "2026-11-15T12:00:00Z"
                    }
                }
            ]
        }
    }
    mock_post.return_value = reponse

    assert dernier_horodatage() == MAINTENANT

    mock_post.assert_called_once()
    reponse.raise_for_status.assert_called_once()

    assert mock_post.call_args.kwargs["auth"] == ("elastic", "test")

    requete = mock_post.call_args.kwargs["json"]
    assert requete["query"]["term"]["indicateur"] == "ind1"
    assert requete["sort"] == [
        {"fenetre_debut": {"order": "desc"}}
    ]


@patch("common.fraicheur_streaming.requests.post")
def test_elasticsearch_vide(mock_post, monkeypatch):
    monkeypatch.setenv("ELASTIC_PASSWORD", "test")

    reponse = Mock()
    reponse.json.return_value = {
        "hits": {"hits": []}
    }
    mock_post.return_value = reponse

    with pytest.raises(RuntimeError, match="Aucune donnée"):
        dernier_horodatage()


@patch("common.fraicheur_streaming.requests.post")
def test_elasticsearch_indisponible(mock_post, monkeypatch):
    monkeypatch.setenv("ELASTIC_PASSWORD", "test")

    mock_post.side_effect = requests.exceptions.ConnectionError(
        "Elasticsearch indisponible"
    )

    with pytest.raises(requests.exceptions.ConnectionError):
        dernier_horodatage()
