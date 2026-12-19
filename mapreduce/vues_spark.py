"""Version Spark du même indicateur : vues par wiki pour une date (#20).

spark-submit vues_spark.py hdfs://…/date=AAAA-MM-JJ/*.gz
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CODE = r"(?i)^(fr|en|es|de|ar|pt|wo)(\.m)?$"

spark = SparkSession.builder.appName("vues_par_wiki").getOrCreate()
champs = F.split("value", " ")
resultat = (
    spark.read.text(sys.argv[1])
    .where(F.size(champs) == 4)
    .where(champs[0].rlike(CODE) & (champs[1] != "") & champs[2].rlike(r"^\d+$"))
    .groupBy(F.concat(F.lower(F.substring_index(champs[0], ".", 1)), F.lit("wiki")).alias("wiki"))
    .agg(F.sum(champs[2].cast("bigint")).alias("vues"))
    .orderBy("wiki")
)
for ligne in resultat.collect():
    print(f"RESULTAT\t{ligne.wiki}\t{ligne.vues}")
spark.stop()
