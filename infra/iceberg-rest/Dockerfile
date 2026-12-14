# syntax=docker/dockerfile:1.7
# Catalogue Iceberg REST avec écriture dans HDFS (issue #5).
# L'image d'origine ne contient pas le client HDFS (« No FileSystem for scheme hdfs ») : on ajoute
# les deux jars clients Hadoop, à la même version que le cluster (infra/hadoop).
# Image « fixture » : prévue par le projet Apache Iceberg pour les tests, pas pour la production.
FROM apache/iceberg-rest-fixture:1.10.1

USER root
RUN mkdir -m 755 /extra
ADD --chmod=644 --checksum=sha256:6443332781f26a7199009d9517cd1eb013fbf54ca1c9759a2a9e487542b1d52a \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/3.4.3/hadoop-client-api-3.4.3.jar /extra/
ADD --chmod=644 --checksum=sha256:bd20267b0555766ae84697dd888f074ca326d8e2ec3c0008928a6ac2966c67de \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.4.3/hadoop-client-runtime-3.4.3.jar /extra/

# Dossier de la base SQLite, à l'utilisateur de l'image : le volume nommé reprend ses droits.
RUN mkdir -p /data && chown iceberg:iceberg /data
USER iceberg

# « java -jar » ignore le classpath : on lance la classe principale avec les jars ajoutés.
CMD ["java", "-Xms64m", "-Xmx256m", "-cp", "iceberg-rest-adapter.jar:/extra/*:/etc/hadoop/conf", "org.apache.iceberg.rest.RESTCatalogServer"]
