# Image de la comparaison MapReduce (#20). L'image HDFS du projet (infra/hadoop) n'a plus les jars
# MapReduce ni Python : on ajoute les deux ici, sans toucher aux services. Jars Java, donc arm64 compris.
# Sommes SHA-1 : celles publiées par Maven Central (https://repo1.maven.org, licence Apache 2.0).
FROM wikipulse/hadoop:3.4.3

USER root
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends python3-minimal; \
    rm -rf /var/lib/apt/lists/*; \
    mkdir -p /opt/mr; cd /opt/mr; \
    for j in \
      hadoop-streaming:258fef61e8ea502e5e54a6acd280c8dc45e859cc \
      hadoop-mapreduce-client-core:d91a0363c0de5ad0219c676db0c428b3a153755c \
      hadoop-mapreduce-client-common:a5554fc926899b29c2f991ddf1e84556ac7b6bba \
      hadoop-mapreduce-client-jobclient:e5b3ce467f83942dc544861000554e5fcb58eb53 \
      hadoop-yarn-api:407505a764fd2f15ee65d82162349275d1bbcbef \
      hadoop-yarn-common:4fe82e0009f7954aeb3f0ddb5a56e13ac4e4d0ee \
      hadoop-yarn-client:79d57ea75b1357ad3d5ea4ecfe3c843b9183ed05 \
    ; do \
      a="${j%:*}"; \
      curl -fsSL --retry 3 -o "$a.jar" "https://repo1.maven.org/maven2/org/apache/hadoop/$a/3.4.3/$a-3.4.3.jar"; \
      echo "${j#*:}  $a.jar" | sha1sum -c -; \
    done
USER hadoop
ENTRYPOINT []
