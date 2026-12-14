"""HDFS → lake.bronze.recentchange pour une date, puis purge au-delà de 30 jours (#12).

spark-submit … --date AAAA-MM-JJ. Ne jamais afficher de ligne de cette table (données en clair).
"""

from datetime import datetime, timedelta, timezone

from common.config import charger_config
from spark.batch.bronze import charger

RETENTION_JOURS = 30


def purger(spark) -> None:
    """Supprime les jours trop anciens, puis les anciens snapshots (sinon lisibles par time travel)."""
    cfg = charger_config()
    table = cfg.table("bronze", "recentchange")
    maintenant = datetime.now(timezone.utc)  # noqa: UP017 (Python 3.10 dans l'image Spark)
    limite = (maintenant - timedelta(days=RETENTION_JOURS)).date()
    spark.sql(f"DELETE FROM {table} WHERE ts < TIMESTAMP '{limite} 00:00:00'")
    spark.sql(
        f"CALL {cfg.iceberg_catalog}.system.expire_snapshots(table => '{table}', "
        f"older_than => TIMESTAMP '{maintenant:%Y-%m-%d %H:%M:%S}', retain_last => 1)"
    )


if __name__ == "__main__":
    # heure=HH.jsonl.gz
    session = charger("recentchange", "json", "heure=*.jsonl.gz", r"heure=(\d{2})\.jsonl\.gz$")
    purger(session)
    session.stop()
