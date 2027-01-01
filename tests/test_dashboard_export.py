"""Export Kibana (#28) : cohérence avec les mappings et règles de confidentialité."""

import importlib.util
import json
import os
import shutil
import subprocess
from pathlib import Path

RACINE = Path(__file__).parent.parent
_spec = importlib.util.spec_from_file_location("generer_export", RACINE / "dashboard" / "generer_export.py")
generer = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(generer)

MAPPINGS = {
    f"wikipulse-{f}": set(
        json.loads((RACINE / "serving" / "templates" / f"{f}.json").read_text())["template"]["mappings"][
            "properties"
        ]
    )
    for f in ("temps-reel", "croise", "batch")
}


def _visuels():
    return [o for o in generer.objets() if o["type"] == "visualization"]


def test_neuf_indicateurs_affiches():
    requetes = " ".join(
        json.loads(v["attributes"]["kibanaSavedObjectMeta"]["searchSourceJSON"])["query"]["query"]
        for v in _visuels()
    )
    for n in range(1, 10):
        assert f"indicateur:ind{n}" in requetes, f"indicateur {n} absent du tableau de bord"


def test_champs_des_visualisations_presents_dans_le_mapping_de_leur_vue():
    for visuel in _visuels():
        vue = visuel["references"][0]["id"]
        etat = json.loads(visuel["attributes"]["visState"])
        for agg in etat["aggs"]:
            champ = agg["params"].get("field")
            assert champ is None or champ.removesuffix(".keyword") in MAPPINGS[vue], (visuel["id"], champ)


def test_references_du_tableau_de_bord_resolues():
    objets = generer.objets()
    ids = {(o["type"], o["id"]) for o in objets}
    for objet in objets:
        for ref in objet["references"]:
            assert (ref["type"], ref["id"]) in ids, (objet["id"], ref)


def test_tableau_rafraichi_toutes_les_30_secondes():
    tableau = next(o for o in generer.objets() if o["type"] == "dashboard")
    assert tableau["attributes"]["refreshInterval"] == {"pause": False, "value": 30000}
    assert tableau["attributes"]["timeRestore"] is True


def test_aucun_identifiant_d_utilisateur_dans_l_export():
    texte = (RACINE / "dashboard" / "kibana_export.ndjson").read_text(encoding="utf-8").lower()
    assert "user_hash" not in texte
    assert '"user"' not in texte


def test_fichier_versionne_identique_au_generateur():
    attendu = "\n".join(json.dumps(o, ensure_ascii=False, sort_keys=True) for o in generer.objets()) + "\n"
    assert (RACINE / "dashboard" / "kibana_export.ndjson").read_text(encoding="utf-8") == attendu


def test_courbes_sans_fenetre_en_cours():
    """Indicateurs 1, 4 et 6 : pas de fenêtre dont la fin est dans le futur (compte partiel)."""
    requetes = {
        v["id"]: json.loads(v["attributes"]["kibanaSavedObjectMeta"]["searchSourceJSON"])["query"]["query"]
        for v in _visuels()
    }
    for id_ in (
        "wikipulse-vis-ind1",
        "wikipulse-vis-ind4",
        "wikipulse-vis-ind4-reference",
        "wikipulse-vis-ind6",
    ):
        assert 'fenetre_fin <= "now"' in requetes[id_], id_


def test_indicateur_6_affiche_une_periode_plus_longue_que_sa_fenetre():
    """Fenêtres d'une heure : sur « now-1h », aucune fenêtre terminée ne serait visible (#93)."""
    objets = generer.objets()
    tableau = next(o for o in objets if o["type"] == "dashboard")
    panneaux = json.loads(tableau["attributes"]["panelsJSON"])
    nom = next(r["name"] for r in tableau["references"] if r["id"] == "wikipulse-vis-ind6")
    panneau = next(p for p in panneaux if p["panelRefName"] == nom)
    assert panneau["embeddableConfig"]["timeRange"] == {"from": "now-3h", "to": "now"}


def test_carte_de_chaleur_heures_en_ordre_numerique():
    """Avec « terms », Kibana affiche 0, 1, 10, 11… 2 (#93)."""
    ind9 = next(v for v in _visuels() if v["id"] == "wikipulse-vis-ind9")
    aggs = json.loads(ind9["attributes"]["visState"])["aggs"]
    heure = next(a for a in aggs if a["params"].get("field") == "heure")
    assert (heure["type"], heure["params"]["interval"]) == ("histogram", 1)


def test_exporter_ne_remplace_pas_le_fichier_genere(tmp_path):
    """L'export de Kibana, d'un autre format, ne doit pas écraser le fichier versionné (#93)."""
    (tmp_path / "dashboard").mkdir()
    shutil.copy(RACINE / "dashboard" / "exporter.sh", tmp_path / "dashboard")
    versionne = tmp_path / "dashboard" / "kibana_export.ndjson"
    versionne.write_text("genere\n")
    faux_curl = tmp_path / "curl"  # écrit « export » dans le fichier donné par -o
    faux_curl.write_text('#!/bin/sh\nwhile [ "$1" != -o ]; do shift; done\necho export > "$2"\n')
    faux_curl.chmod(0o755)
    env = {"PATH": f"{tmp_path}:{os.environ['PATH']}", "ELASTIC_PASSWORD": "factice"}
    subprocess.run(["bash", str(tmp_path / "dashboard" / "exporter.sh")], env=env, check=True)
    assert versionne.read_text() == "genere\n"
    assert (tmp_path / "dashboard" / "kibana_export.local.ndjson").read_text() == "export\n"


def test_vues_de_donnees_sur_les_index_du_groupe(monkeypatch):
    """Serveur DataPulse (#99) : les vues lisent g3-*, les identifiants ne changent pas."""
    monkeypatch.delenv("ES_INDEX_PREFIX", raising=False)
    monkeypatch.setenv("GROUPE", "g3")
    vues = {o["id"]: o["attributes"]["title"] for o in generer.vues_de_donnees()}
    assert vues["wikipulse-temps-reel"] == "g3-temps-reel-*"
    assert vues["wikipulse-batch"] == "g3-batch-*"


def test_champs_texte_agreges_par_keyword_sur_le_serveur(monkeypatch):
    """Sans modèle d'index sur le serveur, « wiki » est un champ text : on agrège wiki.keyword."""

    def champs():
        return {
            a["params"].get("field")
            for v in _visuels()
            for a in json.loads(v["attributes"]["visState"])["aggs"]
            if a["type"] == "terms"
        }

    monkeypatch.delenv("GROUPE", raising=False)
    assert "wiki" in champs()
    monkeypatch.setenv("GROUPE", "g3")
    assert {"wiki.keyword", "acces.keyword", "titre.keyword"} <= champs()
    assert not {"wiki", "acces", "reference", "titre.keyword.keyword"} & champs()
