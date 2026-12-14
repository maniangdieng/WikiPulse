"""HDFS → lake.bronze.pageviews pour une date (#12) : spark-submit … --date AAAA-MM-JJ."""

from spark.batch.bronze import charger

if __name__ == "__main__":
    # pageviews-AAAAMMJJ-HH0000.gz
    charger("pageviews", "ligne", "pageviews-*.gz", r"pageviews-\d{8}-(\d{2})0000\.gz$").stop()
