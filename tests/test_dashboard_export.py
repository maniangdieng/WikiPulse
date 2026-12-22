"""Export Kibana (#28) : cohérence avec les mappings et règles de confidentialité."""

import importlib.util
import json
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
