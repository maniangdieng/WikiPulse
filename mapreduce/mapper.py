#!/usr/bin/env python3
"""Mapper : « code titre vues taille » → « wiki <tab> vues » pour les wikis suivis (#20)."""

import re
import sys

# « fr » = site bureau, « fr.m » = site mobile : même règle que spark/batch/silver_pageviews.py
CODE = re.compile(r"^(fr|en|es|de|ar|pt|wo)(\.m)?$", re.IGNORECASE)


def mapper(lignes):
    for ligne in lignes:
        champs = ligne.rstrip("\n").split(" ")
        if len(champs) != 4:
            continue
        code = CODE.match(champs[0])
        if code and champs[1] and champs[2].isdecimal():
            yield f"{code[1].lower()}wiki\t{champs[2]}"


if __name__ == "__main__":
    # Un titre mal encodé ne doit pas faire échouer le job
    sys.stdin.reconfigure(encoding="utf-8", errors="replace")
    for sortie in mapper(sys.stdin):
        print(sortie)
