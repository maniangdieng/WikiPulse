"""Mapper et reducer Hadoop Streaming de la comparaison MapReduce / Spark (#20)."""

from mapreduce.mapper import mapper
from mapreduce.reducer import reducer


def test_mapper_puis_reducer():
    lignes = [
        "fr Dakar 3 0\n",
        "fr.m Dakar 2 0\n",
        "WO Senegaal 1 0\n",
        "it Roma 9 0\n",  # wiki non suivi
        "fr.d mot 9 0\n",  # autre projet
        "fr Dakar x 0\n",  # nombre invalide
        "fr Dakar 1\n",  # champ manquant
    ]
    assert list(reducer(sorted(mapper(lignes)))) == ["frwiki\t5", "wowiki\t1"]
