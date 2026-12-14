"""HDFS → lake.bronze.pageviews pour une date (#12) : spark-submit … --date AAAA-MM-JJ."""

from spark.batch.bronze import charger

if __name__ == "__main__":
    # pageviews-AAAAMMJJ-HH0000.gz, HH = fin de l'heure couverte
    motif = r"pageviews-(\d{8}-\d{2})0000\.gz$"
    charger("pageviews", "ligne", "pageviews-*.gz", motif, fin_de_periode=True).stop()
