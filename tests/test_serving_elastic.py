from serving.elastic import construire_actions, fabriquer_id, nom_index

CLES = ("indicateur", "fenetre_debut", "wiki")


def test_memes_valeurs_meme_id():
    assert fabriquer_id("ind1", "2026-12-15T12:00:00Z", "frwiki") == fabriquer_id(
        "ind1", "2026-12-15T12:00:00Z", "frwiki"
    )


def test_valeurs_differentes_ids_differents():
    paris = fabriquer_id("ind3", "2026-12-15T12:00:00Z", "frwiki", "Paris")
    dakar = fabriquer_id("ind3", "2026-12-15T12:00:00Z", "frwiki", "Dakar")
    assert paris != dakar


def test_nom_index_par_jour():
    assert nom_index("temps-reel", "2026-12-15T12:01:00Z") == "wikipulse-temps-reel-2026.12.15"


def test_fenetre_recalculee_garde_le_meme_id():
    ligne = {
        "indicateur": "ind1",
        "fenetre_debut": "2026-12-15T12:00:00Z",
        "wiki": "frwiki",
        "nb_modifications": 3,
    }
    avant = construire_actions([ligne], "temps-reel", CLES)[0]
    apres = construire_actions([{**ligne, "nb_modifications": 5}], "temps-reel", CLES)[0]

    assert avant["_index"] == "wikipulse-temps-reel-2026.12.15"
    assert avant["_source"] == ligne
    assert avant["_id"] == apres["_id"]  # même fenêtre : le document sera remplacé
