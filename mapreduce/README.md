# mapreduce/ — comparaison MapReduce / Spark (#20, @Yahyadrame)

Vues par wiki et par jour, calculées avec Hadoop Streaming (`mapper.py`, `reducer.py`) puis avec Spark
(`vues_spark.py`). `lancer.sh AAAA-MM-JJ` construit l'image, lance les deux et compare les résultats.
Mesures : [`RESULTATS.md`](RESULTATS.md).
