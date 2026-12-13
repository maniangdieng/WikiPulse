# Image HDFS multi-architecture (linux/amd64 et linux/arm64), issue #3.
#
# Les images officielles apache/hadoop n'existent qu'en amd64 : elles ne démarrent pas sur la
# VM Oracle Ampere (arm64). On construit donc l'image à partir des archives Apache, en prenant
# celle de l'architecture cible. Les sommes SHA-512 sont figées ici : une archive modifiée fait
# échouer la construction.
#
# Java 11 : Hadoop 3.4 ne prend officiellement en charge que Java 8 et 11 à l'exécution.
FROM eclipse-temurin:11-jre-noble

ARG HADOOP_VERSION=3.4.3
ARG SHA512_AMD64=e25be7e57b4d3c5bfe83895844321a21d6cf7331266d524d8983c27cf484e576c3d79b3b60d590f8cddecf16229d0e232de2491b1b61b362ee7d67072c7290e1
ARG SHA512_ARM64=2f5c1719b801eedecc5bbed0d4c6d61d7c4850dbb5944fb79da24474f694cb5d0f00b07d1b54cade83f6ca492e1697225f47737cc1a4478ca04102062cf314d5
ARG TARGETARCH

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:$PATH \
    TZ=UTC

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends curl ca-certificates; \
    rm -rf /var/lib/apt/lists/*; \
    case "$TARGETARCH" in \
      amd64) archive="hadoop-${HADOOP_VERSION}.tar.gz";         somme="$SHA512_AMD64" ;; \
      arm64) archive="hadoop-${HADOOP_VERSION}-aarch64.tar.gz"; somme="$SHA512_ARM64" ;; \
      *) echo "Architecture non prise en charge : $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    for base in https://dlcdn.apache.org https://archive.apache.org/dist; do \
      curl -fsSL --retry 3 -o /tmp/hadoop.tgz "$base/hadoop/common/hadoop-${HADOOP_VERSION}/$archive" && break; \
    done; \
    echo "$somme  /tmp/hadoop.tgz" | sha512sum -c -; \
    mkdir -p "$HADOOP_HOME"; \
    tar -xzf /tmp/hadoop.tgz -C "$HADOOP_HOME" --strip-components=1; \
    rm /tmp/hadoop.tgz; \
    # Allège l'image : documentation, sources, outils cloud, jars YARN et MapReduce, bibliothèques
    # natives statiques ou C++ (~300 Mo), inutiles au NameNode et au DataNode.
    # Les dossiers yarn/ et mapreduce/ restent (vides) : les scripts hadoop vérifient leur présence.
    rm -rf "$HADOOP_HOME"/share/doc "$HADOOP_HOME"/share/hadoop/tools \
           "$HADOOP_HOME"/share/hadoop/yarn/* "$HADOOP_HOME"/share/hadoop/mapreduce/* \
           "$HADOOP_HOME"/share/hadoop/*/sources "$HADOOP_HOME"/share/hadoop/*/jdiff \
           "$HADOOP_HOME"/lib/native/*.a "$HADOOP_HOME"/lib/native/libhdfspp* \
           "$HADOOP_HOME"/lib/native/libnativetask* "$HADOOP_HOME"/lib/native/examples; \
    groupadd --system hadoop; \
    useradd --system --gid hadoop --home-dir /data --shell /usr/sbin/nologin hadoop; \
    mkdir -p /data/namenode /data/datanode "$HADOOP_HOME"/logs; \
    chown -R hadoop:hadoop /data "$HADOOP_HOME"/logs

COPY --chmod=755 demarrer.sh /usr/local/bin/demarrer.sh

USER hadoop
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/demarrer.sh"]
