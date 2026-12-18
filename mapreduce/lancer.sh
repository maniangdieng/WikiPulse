#!/usr/bin/env bash
# Compare MapReduce (Hadoop Streaming) et Spark sur les vues par wiki d'une date (#20).
# Usage : mapreduce/lancer.sh AAAA-MM-JJ [nombre d'essais]   (HDFS démarré : make up PROFILS=stockage)
set -euo pipefail

cd "$(dirname "$0")/.."
date_jour="${1:?usage : $0 AAAA-MM-JJ [essais]}"
essais="${2:-3}"
entree="hdfs://namenode:8020/datalake/bronze/pageviews/date=$date_jour/*.gz"
sortie="$(mktemp -d)"
trap 'rm -rf "$sortie"' EXIT

docker build -q -t wikipulse/mapreduce:3.4.3 mapreduce >/dev/null

# Mêmes limites pour les deux moteurs, qui tournent chacun dans un seul conteneur (mode local)
commun=(--rm --network wikipulse_default --cpus 2 --memory 1536m -e TZ=UTC -e HADOOP_USER_NAME=wikipulse
        -v "$PWD/mapreduce:/w:ro")

mapreduce() {
  docker run "${commun[@]}" \
    -v "$PWD/infra/hadoop/conf/core-site.xml:/opt/hadoop/etc/hadoop/core-site.xml:ro" \
    -e HADOOP_CLASSPATH='/opt/mr/*' -e HADOOP_CLIENT_OPTS=-Xmx1g \
    wikipulse/mapreduce:3.4.3 bash -c '
      hadoop jar /opt/mr/hadoop-streaming.jar \
        -D mapreduce.framework.name=local -D mapreduce.local.map.tasks.maximum=2 \
        -D mapreduce.job.reduces=1 \
        -input "$1" -output file:///tmp/sortie \
        -mapper "python3 /w/mapper.py" -combiner "python3 /w/reducer.py" \
        -reducer "python3 /w/reducer.py" >/tmp/mr.log 2>&1 || { tail -30 /tmp/mr.log >&2; exit 1; }
      cat /tmp/sortie/part-*' _ "$entree" | sort
}

spark() {
  docker run "${commun[@]}" wikipulse/spark:4.1.4 \
    /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g /w/vues_spark.py "$entree" \
    2>"$sortie/spark.log" | sed -n 's/^RESULTAT\t//p' | sort || { tail -30 "$sortie/spark.log" >&2; exit 1; }
}

for i in $(seq "$essais"); do
  for moteur in mapreduce spark; do
    debut=$(date +%s.%N)
    "$moteur" >"$sortie/$moteur.tsv"
    echo "essai $i $moteur : $(echo "$(date +%s.%N) - $debut" | bc) s"
  done
  [ -s "$sortie/spark.tsv" ] || { echo "Résultat vide" >&2; exit 1; }
  diff "$sortie/mapreduce.tsv" "$sortie/spark.tsv" && echo "essai $i : résultats identiques"
done
cat "$sortie/spark.tsv"
