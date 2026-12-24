"""Script dashboard/importer.sh : refus des mots de passe d'exemple, JSON du compte correcteur.

Un faux `curl` remplace le vrai : il répond 200 au test de Kibana et enregistre ce que le script envoie.
"""

import json
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parent.parent / "dashboard" / "importer.sh"

pytestmark = pytest.mark.skipif(
    sys.platform == "win32" or shutil.which("bash") is None, reason="script bash, testé sous Linux (CI)"
)

FAUX_CURL = """#!/usr/bin/env bash
# Test de disponibilité de Kibana (option -w) : répond 200. Sinon, enregistre l'URL et le corps reçu.
if [[ "$*" == *"-w"* ]]; then printf 200; exit 0; fi
url=""; for argument in "$@"; do [[ "$argument" == http* ]] && url="$argument"; done
if [[ "$*" == *"--data-binary @-"* ]]; then body="$(cat)"; else body=""; fi
printf '%s\\x1f%s\\x1e' "$url" "$body" >> "$ENREGISTREMENT"
"""


def _lancer(tmp_path, mot_de_passe):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    curl = bin_dir / "curl"
    curl.write_text(FAUX_CURL, encoding="utf-8")
    curl.chmod(curl.stat().st_mode | stat.S_IEXEC)
    enregistrement = tmp_path / "requetes.tsv"
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "ENV_FILE": "/dev/null",  # ne lit pas le .env de la machine
        "ELASTIC_PASSWORD": "mot-de-passe-elastic",
        "KIBANA_GRADER_PASSWORD": mot_de_passe,
        "ENREGISTREMENT": str(enregistrement),
    }
    resultat = subprocess.run(
        ["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=60, check=False
    )
    return resultat, enregistrement


@pytest.mark.parametrize("mot_de_passe", ["changeme", "ChangeMe", "court", "1234567"])
def test_refuse_un_mot_de_passe_d_exemple_ou_trop_court(tmp_path, mot_de_passe):
    resultat, enregistrement = _lancer(tmp_path, mot_de_passe)

    assert resultat.returncode != 0
    assert "KIBANA_GRADER_PASSWORD refusé" in resultat.stderr
    assert not enregistrement.exists()  # aucune requête envoyée avant le refus


def test_json_du_compte_correcteur_garde_les_caracteres_speciaux(tmp_path):
    mot_de_passe = "pa\"ss\\mot $HOME `x` 'q'"

    resultat, enregistrement = _lancer(tmp_path, mot_de_passe)

    assert resultat.returncode == 0, resultat.stderr
    # un enregistrement = URL, séparateur \x1f, corps ; enregistrements séparés par \x1e
    lignes = [
        e.split("\x1f", 1) for e in enregistrement.read_text(encoding="utf-8").split("\x1e") if "\x1f" in e
    ]
    corps_utilisateur = next(corps for url, corps in lignes if url.endswith("/_security/user/correcteur"))
    utilisateur = json.loads(corps_utilisateur)
    assert utilisateur["password"] == mot_de_passe
    assert utilisateur["roles"] == ["wikipulse_lecteur"]
    corps_role = next(corps for url, corps in lignes if url.endswith("/_security/role/wikipulse_lecteur"))
    assert json.loads(corps_role)["indices"][0]["names"] == ["wikipulse-*"]


def test_groupe_de_la_ligne_de_commande_prime_sur_env_vide(tmp_path):
    """.env copié du modèle contient « GROUPE= » : le mode serveur doit rester actif (#99)."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    curl = bin_dir / "curl"
    faux_curl = '#!/bin/sh\necho "$@" >> "$ENREGISTREMENT"\necho \'{"success":true}\'\n'
    curl.write_text(faux_curl, encoding="utf-8")
    curl.chmod(curl.stat().st_mode | stat.S_IEXEC)
    fichier_env = tmp_path / "env"
    fichier_env.write_text("GROUPE=\n", encoding="utf-8")
    enregistrement = tmp_path / "requetes.txt"
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "ENV_FILE": str(fichier_env),
        "GROUPE": "g3",
        "KIBANA_USER": "g3e1",
        "KIBANA_PASSWORD": "factice",
        "ENREGISTREMENT": str(enregistrement),
    }

    resultat = subprocess.run(
        ["bash", str(SCRIPT.resolve())], env=env, capture_output=True, text=True, timeout=60, check=False
    )

    assert resultat.returncode == 0, resultat.stderr
    assert "/s/g3/api/saved_objects/_import" in enregistrement.read_text(encoding="utf-8")
