"""Exécute un script de sql/ dans l'espace Iceberg du groupe (#95).

    spark-submit common/sql.py sql/gold.sql            # depuis la racine du dépôt
    GROUPE=g3 spark-submit common/sql.py sql/gold.sql  # serveur DataPulse : lake.g3_gold.…

Les scripts de sql/ sont écrits avec les noms locaux (lake.bronze, lake.silver, lake.gold,
lake.quarantine, lake.demo) : ils restent lisibles et se lancent tels quels avec spark-sql en local.
Sur le serveur partagé, chaque groupe a ses propres espaces (lake.g3_gold…) : ce programme réécrit
les noms avec common.config, puis exécute les instructions une par une et affiche les résultats.
"""

from __future__ import annotations

import sys
from pathlib import Path

# Lancé par chemin (spark-submit common/sql.py …), Python ne voit que le dossier common/ : on ajoute
# la racine du dépôt pour trouver le paquet common, quel que soit le PYTHONPATH de la machine.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.config import Config, charger_config  # noqa: E402


def instructions(texte: str) -> list[str]:
    """Découpe un script en instructions : commentaires « -- » retirés, séparateur « ; » en fin de ligne.

    Suffisant pour nos scripts (aucun « ; » dans une chaîne ni au milieu d'une ligne) ; ce n'est pas
    un analyseur SQL complet.
    """
    lignes = []
    for ligne in texte.splitlines():
        code = ligne.split("--", 1)[0].rstrip()
        if code:
            lignes.append(code)
    blocs, courant = [], []
    for ligne in lignes:
        courant.append(ligne)
        if ligne.endswith(";"):
            blocs.append("\n".join(courant)[:-1].strip())
            courant = []
    if courant:
        blocs.append("\n".join(courant).strip())
    return [b for b in blocs if b]


def preparer(chemin: str | Path, cfg: Config | None = None) -> list[str]:
    """Instructions du script, avec les espaces Iceberg du groupe."""
    cfg = cfg or charger_config()
    return instructions(cfg.qualifier_sql(Path(chemin).read_text(encoding="utf-8")))


def main(arguments: list[str]) -> int:
    if len(arguments) != 1:
        print("Usage : spark-submit common/sql.py sql/<script>.sql", file=sys.stderr)
        return 2
    from common.spark import creer_spark  # import tardif : preparer() se teste sans Spark

    spark = creer_spark(f"sql-{Path(arguments[0]).stem}")
    for requete in preparer(arguments[0]):
        print(f"\n>>> {requete.splitlines()[0][:100]}")
        spark.sql(requete).show(50, truncate=False)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
