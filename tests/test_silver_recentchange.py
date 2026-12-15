"""Tests du passage bronze → silver du flux recentchange (#16)."""

import json
from datetime import datetime

import pytest

from common.pseudonymize import pseudonymiser
from spark.batch.silver_recentchange import COLONNES_QUARANTAINE, COLONNES_SILVER, classer

pytestmark = pytest.mark.spark
H = datetime(2026, 12, 13, 6)


def _evenement(meta_id="a", **champs):
    base = {"wiki": "frwiki", "type": "edit", "namespace": 0, "title": "Dakar", "bot": False}
    base |= {"timestamp": 1797055200, "user": "Awa", "meta": {"id": meta_id}} | champs
    return json.dumps(base)


def _classer(spark, *jsons):
    return classer(spark.createDataFrame([(j, H) for j in jsons], "json string, ts timestamp"))


def test_aucun_pseudonyme_en_clair(spark):
    df = _classer(
        spark,
        _evenement("a", user="Fatou"),
        _evenement("b", user="Fatou", namespace=3, title="User talk:Fatou"),
        _evenement("c", user="192.0.2.7", namespace=2, title="User:192.0.2.7"),
    )
    lignes = df.select(COLONNES_SILVER).collect()
    assert "json" not in df.columns and "user" not in df.columns
    assert "Fatou" not in str(lignes) and "192.0.2.7" not in str(lignes)
    r = {x.meta_id: x for x in lignes}
    assert r["a"].title == "Dakar" and r["b"].title is None
    assert r["a"].user_hash == r["b"].user_hash == pseudonymiser("Fatou")


def test_rejets_filtres_et_doublons(spark):
    df = _classer(
        spark,
        _evenement("a"),
        _evenement("a"),
        _evenement("b", wiki="itwiki"),
        _evenement("c", type=None),
        _evenement("d", timestamp=None),
        "pas du json",
    )
    obtenu = sorted((r.meta_id or "", r.suivi, r.motif_rejet or "") for r in df.collect())
    absent = "champ_obligatoire_absent"
    assert obtenu == [
        ("", True, absent),
        ("a", True, ""),
        ("a", True, "doublon"),
        ("b", False, ""),
        ("c", True, absent),
        ("d", True, absent),
    ]
    assert set(COLONNES_QUARANTAINE) <= set(df.columns)
