# syntax=docker/dockerfile:1.7
# Image Spark du projet (issue #5) : image officielle + jar Iceberg + configuration.
# Les versions doivent correspondre à common/spark.py.
FROM apache/spark:4.1.4-python3

ADD --chmod=644 --checksum=sha256:3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar /opt/spark/jars/

# Bibliothèque Elasticsearch du job streaming (issue #22) : même version que requirements.txt.
USER root
RUN pip install --no-cache-dir elasticsearch==8.19.3

# Créer le dossier avant la copie : « COPY --chmod=644 » le rendrait illisible.
RUN mkdir -p -m 755 /opt/spark/conf
USER spark
COPY --chmod=644 spark-defaults.conf /opt/spark/conf/spark-defaults.conf
