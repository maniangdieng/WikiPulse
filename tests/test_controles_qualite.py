"""Tests des contrôles qualité Gold (issue #26)."""

from datetime import datetime

import pytest

from spark.batch.controles_qualite import (
    verifier_fraicheur,
    verifier_nulls,
    verifier_unicite,
)

pytestmark = pytest.mark.spark


def test_unicite_valide(spark):
    df = spark.createDataFrame(
        [(1,), (2,), (3,)],
        ["id_wiki"],
    )

    verifier_unicite(df, "dim_wiki", ["id_wiki"])


def test_unicite_doublon(spark):
    df = spark.createDataFrame(
        [(1,), (1,), (2,)],
        ["id_wiki"],
    )

    with pytest.raises(ValueError, match="clés dupliquées"):
        verifier_unicite(df, "dim_wiki", ["id_wiki"])


def test_nulls_valide(spark):
    df = spark.createDataFrame(
        [(1, "frwiki"), (2, "enwiki")],
        ["id_wiki", "wiki"],
    )

    verifier_nulls(df, "dim_wiki", ["id_wiki", "wiki"])


def test_nulls_detectes(spark):
    df = spark.createDataFrame(
        [(1, "frwiki"), (2, None)],
        ["id_wiki", "wiki"],
    )

    with pytest.raises(ValueError, match="valeurs NULL"):
        verifier_nulls(df, "dim_wiki", ["id_wiki", "wiki"])


def test_fraicheur_valide(spark):
    df = spark.createDataFrame(
        [(datetime(2026, 11, 15, 10),)],
        ["ts"],
    )

    verifier_fraicheur(df, "2026-11-15")


def test_fraicheur_invalide(spark):
    df = spark.createDataFrame(
        [(datetime(2026, 11, 14, 10),)],
        ["ts"],
    )

    with pytest.raises(ValueError, match="fraîcheur"):
        verifier_fraicheur(df, "2026-11-15")


def test_fraicheur_table_vide(spark):
    df = spark.createDataFrame(
        [],
        "ts TIMESTAMP",
    )

    with pytest.raises(ValueError, match="fraîcheur"):
        verifier_fraicheur(df, "2026-11-15")
