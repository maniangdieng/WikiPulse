"""Contrôles qualité des tables Gold (issue #26)."""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import functions as F

from common.config import charger_config
from common.logs import get_logger
from common.spark import creer_spark

TABLES_GOLD = {
    "dim_temps": {
        "cles": ["ts"],
        "obligatoires": [
            "ts",
            "date",
            "annee",
            "mois",
            "jour",
            "heure",
            "jour_semaine",
            "est_weekend",
        ],
    },
    "dim_wiki": {
        "cles": ["id_wiki"],
        "obligatoires": ["id_wiki", "wiki", "langue", "nom"],
    },
    "dim_acces": {
        "cles": ["id_acces"],
        "obligatoires": ["id_acces", "acces"],
    },
    "dim_page": {
        "cles": ["id_page"],
        "obligatoires": ["id_page", "wiki", "titre"],
    },
    "fait_consultation": {
        "cles": ["ts", "id_wiki", "id_page", "id_acces"],
        "obligatoires": [
            "ts",
            "id_wiki",
            "id_page",
            "id_acces",
            "count_views",
            "total_response_size",
        ],
    },
}


def verifier_unicite(df, table, cles):
    """Vérifier que les clés de la table sont uniques."""
    doublons = (
        df.groupBy(*cles)
        .count()
        .filter("count > 1")
        .limit(1)
        .count()
    )

    if doublons > 0:
        raise ValueError(
            f"Contrôle qualité échoué : clés dupliquées "
            f"dans {table} sur {cles}"
        )


def verifier_nulls(df, table, colonnes):
    """Vérifier l'absence de valeurs nulles obligatoires."""
    condition = " OR ".join(
        f"`{colonne}` IS NULL" for colonne in colonnes
    )

    lignes_invalides = df.filter(condition).limit(1).count()

    if lignes_invalides > 0:
        raise ValueError(
            f"Contrôle qualité échoué : valeurs NULL "
            f"dans les colonnes obligatoires de {table}"
        )


def verifier_fraicheur(df, date_execution):
    """Vérifier la présence des 24 heures de la date exécutée."""
    jour = date.fromisoformat(date_execution)

    heures = (
        df.filter(F.to_date("ts") == F.lit(jour))
        .select(F.hour("ts"))
        .distinct()
        .count()
    )

    if heures != 24:
        raise ValueError(
            "Contrôle qualité échoué : fraîcheur des données. "
            f"{heures}/24 heures présentes pour {jour}"
        )


def main():
    """Exécuter les trois contrôles qualité."""
    parser = argparse.ArgumentParser(
        description="Contrôles qualité des tables Gold"
    )
    parser.add_argument(
        "--date",
        required=True,
        type=date.fromisoformat,
        help="Date à contrôler (AAAA-MM-JJ)",
    )
    args = parser.parse_args()

    cfg = charger_config()
    log = get_logger("controles_qualite")
    spark = creer_spark("controles_qualite", cfg=cfg)

    try:
        for nom, regles in TABLES_GOLD.items():
            table = cfg.table("gold", nom)
            df = spark.table(table)

            # Limiter le contrôle d'unicité des faits à la date exécutée.
            df_unicite = df

            if nom == "fait_consultation":
                df_unicite = df.filter(
                    F.to_date("ts") == F.lit(args.date)
                )

            verifier_unicite(
                df_unicite, table, regles["cles"]
            )
            log.info("Unicité OK : %s", table)

            verifier_nulls(df, table, regles["obligatoires"])
            log.info("Absence de NULL OK : %s", table)

        fait = spark.table(
            cfg.table("gold", "fait_consultation")
        )

        verifier_fraicheur(fait, args.date.isoformat())
        log.info("Fraîcheur OK : %s", args.date)

        log.info(
            "Tous les contrôles qualité ont réussi pour le %s",
            args.date,
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
