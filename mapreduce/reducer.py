#!/usr/bin/env python3
"""Reducer (et combiner) : additionne les vues de chaque wiki. L'entrée est triée par clé (#20)."""

import sys
from itertools import groupby


def reducer(lignes):
    paires = (ligne.rstrip("\n").split("\t") for ligne in lignes)
    for wiki, groupe in groupby(paires, key=lambda paire: paire[0]):
        yield f"{wiki}\t{sum(int(vues) for _, vues in groupe)}"


if __name__ == "__main__":
    for sortie in reducer(sys.stdin):
        print(sortie)
