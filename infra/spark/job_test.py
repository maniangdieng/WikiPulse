"""Job de test (issue #5) : crée lake.test.ping, insère, relit.

La table reste en place pour que verifier.sh contrôle ses fichiers dans HDFS, puis la supprime.
"""

from common.spark import creer_spark

spark = creer_spark("test_socle")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.test")
spark.sql("CREATE OR REPLACE TABLE lake.test.ping (id INT, message STRING) USING iceberg")
spark.sql("INSERT INTO lake.test.ping VALUES (1, 'ping')")
lignes = [tuple(ligne) for ligne in spark.table("lake.test.ping").collect()]
assert lignes == [(1, "ping")], f"relecture inattendue : {lignes}"
print("OK : écriture et relecture de lake.test.ping")
spark.stop()
