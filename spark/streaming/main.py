"""Point d'entrée unique du streaming sur le serveur DataPulse (#98).

Le service `streaming-g3` lance ce seul fichier avec `spark-submit --master local[1]
--driver-memory 512m` : un cœur pour tout. Il démarre dans la même session les indicateurs 1 à 6
(streaming_job.py) et l'archivage silver (flux_silver.py). Si une requête s'arrête, le processus
s'arrête aussi et le service le relance ; les checkpoints reprennent là où il en était.

Variables facultatives : STREAMING_SORTIE (défaut « elasticsearch,iceberg »).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # racine du dépôt

from common.config import charger_config  # noqa: E402
from common.spark import creer_spark  # noqa: E402
from spark.streaming import flux_silver, streaming_job  # noqa: E402

NOM_JOB = "streaming"
# Un seul cœur : 8 partitions multiplieraient les tâches et les fichiers d'état pour rien.
# Figé par les checkpoints au premier lancement sur le serveur.
SHUFFLE_PARTITIONS = 2
# Au-delà du débit attendu sur 5 min, pour rattraper un retard sans charger tout Kafka d'un coup.
MAX_OFFSETS_ARCHIVE = 20_000


def main() -> None:
    cfg = charger_config()
    sorties = streaming_job.lire_sorties(os.environ.get("STREAMING_SORTIE") or "elasticsearch,iceberg")
    # En local, limiter les cœurs et la mémoire ; sur le serveur, spark-submit les fixe déjà.
    spark = creer_spark(NOM_JOB, cfg=cfg, conf=None if cfg.groupe else streaming_job.RESSOURCES)
    spark.conf.set("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
    spark.sparkContext.setLogLevel("WARN")

    streaming_job.demarrer_indicateurs(spark, cfg, sorties)
    flux_silver.demarrer_archive(spark, cfg, max_offsets=MAX_OFFSETS_ARCHIVE)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
