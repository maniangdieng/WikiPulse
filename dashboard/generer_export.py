# ruff: noqa: E501  (visualisations décrites une par ligne logique : plus lisible que découpées)
"""Génère dashboard/kibana_export.ndjson : vues de données, 9 visualisations et le tableau de bord (#28).

    python dashboard/generer_export.py

Visualisations « basées sur des agrégations » (type legacy de Kibana 8) : leur définition est un
petit JSON lisible, donc versionnable et relu en review. Le tableau de bord regroupe les 9
indicateurs par question métier de la fiche de cadrage et se rafraîchit toutes les 30 s.
Aucun champ d'identifiant d'utilisateur n'existe dans les index : uniquement des comptages.

Ce script est la seule source du fichier. Après un essai de réglage dans Kibana, dashboard/exporter.sh
écrit un export local (non suivi par Git) : reporter le réglage ici puis régénérer.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # pour importer common/

from common.config import charger_config  # noqa: E402

SORTIE = Path(__file__).parent / "kibana_export.ndjson"
ID_TABLEAU = "wikipulse-tableau-de-bord"

# Une fenêtre dont la fin est dans le futur est encore en cours de remplissage : son compte est partiel
# (la minute en cours, la dernière heure de l'indicateur 6). Les courbes ne montrent que les fenêtres terminées.
FENETRE_TERMINEE = 'fenetre_fin <= "now"'

# Fenêtre glissante qui couvre les 15 dernières minutes : elle a commencé il y a 13 à 16 minutes.
DERNIERE_FENETRE_15MIN = 'fenetre_debut >= "now-16m" and fenetre_debut <= "now-13m"'

CHAMPS_TEXTE_SERVEUR = {"wiki", "acces", "reference"}

VUES = {  # id -> (famille d'index, champ de temps)
    "wikipulse-temps-reel": ("temps-reel", "fenetre_debut"),
    "wikipulse-croise": ("croise", "fenetre_debut"),
    # Les indicateurs batch sont datés du jour des consultations (novembre) : sans champ de temps,
    # ils ne dépendent pas de la période choisie pour le temps réel.
    "wikipulse-batch": ("batch", None),
}


def _agg(id_, type_, schema, **params):
    return {"id": str(id_), "enabled": True, "type": type_, "schema": schema, "params": params}


def _metrique(id_, type_, champ=None, libelle=None):
    params = {"field": champ} if champ else {}
    if libelle:
        params["customLabel"] = libelle
    return _agg(id_, type_, "metric", **params)


def _termes(id_, schema, champ, taille, ordre_par="_key", sens="asc", libelle=None):
    libelle = libelle or champ
    # Serveur : nos modèles d'index n'y sont pas installés, Elasticsearch a donc typé ces champs en
    # « text », non agrégeable, avec un sous-champ « .keyword ». En local, ils sont déjà en « keyword ».
    if charger_config().groupe and champ in CHAMPS_TEXTE_SERVEUR:
        champ = f"{champ}.keyword"
    return _agg(
        id_, "terms", schema, field=champ, size=taille, order=sens, orderBy=ordre_par,
        otherBucket=False, missingBucket=False, customLabel=libelle,
    )  # fmt: skip


def _temps(id_, schema="segment", intervalle="1m"):
    return _agg(
        id_,
        "date_histogram",
        schema,
        field="fenetre_debut",
        interval=intervalle,
        min_doc_count=1,
        drop_partials=False,
    )


def _vis(id_, titre, vue, type_, aggs, requete="", params=None, description=""):
    etat = {"title": titre, "type": type_, "aggs": aggs, "params": params or {}}
    recherche = {
        "query": {"query": requete, "language": "kuery"},
        "filter": [],
        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
    }
    return {
        "id": id_,
        "type": "visualization",
        "attributes": {
            "title": titre,
            "description": description,
            "visState": json.dumps(etat, ensure_ascii=False),
            "uiStateJSON": "{}",
            "version": 1,
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(recherche)},
        },
        "references": [
            {"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": vue}
        ],
    }


def _courbes(mode="normal"):
    return {
        "type": "line" if mode == "normal" else "histogram",
        "addLegend": True,
        "addTooltip": True,
        "legendPosition": "right",
    }


def visualisations():
    tr, cr, ba = "wikipulse-temps-reel", "wikipulse-croise", "wikipulse-batch"
    return [
        # --- Question 1 : l'activité est-elle plus ou moins forte que d'habitude ? -----------------
        _vis("wikipulse-vis-ind1", "1. Modifications par minute et par wiki", tr, "line",
             [_metrique(1, "sum", "nb_modifications", "Modifications"), _temps(2), _termes(3, "group", "wiki", 10, libelle="Wiki")],
             f"indicateur:ind1 and {FENETRE_TERMINEE}", _courbes(),
             "Fenêtre fixe d'une minute. La minute en cours est partielle : lire la dernière minute terminée."),
        _vis("wikipulse-vis-ind4", "4. Écart à la moyenne historique (%), même heure et même jour de semaine", cr, "line",
             [_metrique(1, "avg", "ecart_pct", "Écart moyen (%)"), _temps(2, intervalle="5m"), _termes(3, "group", "wiki", 10, libelle="Wiki")],
             f"indicateur:ind4 and {FENETRE_TERMINEE}", _courbes(),
             "Positif : plus actif que d'habitude. Le champ reference indique jour_semaine ou le repli toutes_journees."),
        _vis("wikipulse-vis-ind4-reference", "4. Référence utilisée et jours d'historique", cr, "table",
             [_metrique(1, "max", "nb_jours_historique", "Jours d'historique"), _termes(2, "bucket", "wiki", 10, libelle="Wiki"),
              _termes(3, "bucket", "reference", 2, libelle="Référence")],
             f"indicateur:ind4 and fenetre_debut >= \"now-15m\" and {FENETRE_TERMINEE}", {"perPage": 10, "showTotal": False},
             "Affiche le jour de repli quand le jour de semaine a moins de 2 occurrences."),
        _vis("wikipulse-vis-ind6", "6. Intensité éditoriale (modifications pour 100 000 vues)", cr, "line",
             [_metrique(1, "max", "modifs_pour_100k_vues", "Pour 100 000 vues"), _temps(2, intervalle="5m"), _termes(3, "group", "wiki", 10, libelle="Wiki")],
             f"indicateur:ind6 and {FENETRE_TERMINEE}", _courbes(),
             "Modifications de la dernière heure rapportées aux vues historiques de la même heure."),
        # --- Question 2 : quels articles sont modifiés en masse, déjà lus ou nouveaux ? -----------
        _vis("wikipulse-vis-ind3", "3. Les 10 pages les plus modifiées sur 15 minutes (frwiki)", tr, "table",
             [_metrique(1, "max", "nb_modifications", "Modifications"), _termes(2, "bucket", "titre.keyword", 10, "1", "desc", "Page")],
             f"indicateur:ind3 and wiki:frwiki and {DERNIERE_FENETRE_15MIN}", {"perPage": 10, "showTotal": False},
             "Fenêtre glissante de 15 minutes, pas d'une minute."),
        _vis("wikipulse-vis-ind5", "5. Pages modifiées en direct et vues moyennes par jour (frwiki)", cr, "table",
             [_metrique(1, "max", "nb_modifications", "Modifications (15 min)"), _metrique(2, "max", "vues_moyennes_jour", "Vues par jour"),
              _termes(3, "bucket", "titre.keyword", 10, "1", "desc", "Page")],
             f"indicateur:ind5 and wiki:frwiki and {DERNIERE_FENETRE_15MIN}", {"perPage": 10, "showTotal": False},
             "Vues vides : page absente de l'historique, donc sujet apparu récemment."),
        _vis("wikipulse-vis-ind2", "2. Robots et humains par wiki", tr, "histogram",
             [_metrique(1, "sum", "nb_bots", "Robots"), _metrique(2, "sum", "nb_humains", "Humains"), _termes(3, "segment", "wiki", 10, libelle="Wiki")],
             "indicateur:ind2 and fenetre_debut >= \"now-15m\"", _courbes("barres"),
             "Fenêtres fixes de 5 minutes sur les 15 dernières minutes."),
        # --- Question 3 : langue, heure, support (indicateurs batch, Pageviews) --------------------
        _vis("wikipulse-vis-ind7", "7. Top 20 des articles les plus consultés (frwiki)", ba, "table",
             [_metrique(1, "max", "vues", "Vues"), _termes(2, "bucket", "jour", 14, "_key", "desc", "Jour"),
              _termes(3, "bucket", "rang", 20, "_key", "asc", "Rang"), _termes(4, "bucket", "titre.keyword", 1, "1", "desc", "Article")],
             "indicateur:ind7 and wiki:frwiki", {"perPage": 20, "showTotal": False},
             "Un classement par jour : restreindre la table à un jour avec le filtre jour."),
        _vis("wikipulse-vis-ind8", "8. Répartition des consultations par support", ba, "histogram",
             [_metrique(1, "sum", "vues", "Vues"), _termes(2, "segment", "wiki", 10, libelle="Wiki"), _termes(3, "group", "acces", 3, libelle="Support")],
             "indicateur:ind8", _courbes("barres") | {"mode": "percentage"},
             "desktop et mobile-web : les fichiers Pageviews n'isolent pas l'application mobile."),
        _vis("wikipulse-vis-ind9", "9. Carte de chaleur des consultations (heure × jour de semaine, frwiki)", ba, "heatmap",
             [_metrique(1, "sum", "vues", "Vues"), _agg(2, "histogram", "segment", field="heure", interval=1, min_doc_count=False, customLabel="Heure (UTC)"),
              _termes(3, "group", "jour_semaine", 7, libelle="Jour (1 = lundi)")],
             "indicateur:ind9 and wiki:frwiki", {"addLegend": True, "addTooltip": True}),
    ]  # fmt: skip


def vues_de_donnees():
    objets = []
    cfg = charger_config()
    for id_, (famille, champ_temps) in VUES.items():
        # L'id reste stable ; seuls les index lus changent : alias wikipulse-* en local, motif g3-…-* sur le
        # serveur, où l'alias n'existe pas (il vient de nos modèles d'index, non installés).
        titre = cfg.alias_es(famille) + ("-*" if cfg.groupe else "")
        attributs = {"title": titre, "name": titre}
        if champ_temps:
            attributs["timeFieldName"] = champ_temps
        objets.append({"id": id_, "type": "index-pattern", "attributes": attributs, "references": []})
    return objets


def tableau_de_bord(visuels):
    # Grille de 48 colonnes : (visualisation, x, y, largeur, hauteur), groupées par question métier.
    disposition = {
        "wikipulse-vis-ind1": (0, 0, 24, 14), "wikipulse-vis-ind4": (24, 0, 24, 14),
        "wikipulse-vis-ind6": (0, 14, 24, 12), "wikipulse-vis-ind4-reference": (24, 14, 24, 12),
        "wikipulse-vis-ind3": (0, 26, 16, 14), "wikipulse-vis-ind5": (16, 26, 20, 14), "wikipulse-vis-ind2": (36, 26, 12, 14),
        "wikipulse-vis-ind7": (0, 40, 20, 18), "wikipulse-vis-ind8": (20, 40, 12, 18), "wikipulse-vis-ind9": (32, 40, 16, 18),
    }  # fmt: skip
    # Fenêtres d'une heure pour l'indicateur 6 : sur « now-1h », aucune fenêtre terminée ne serait visible.
    periodes = {"wikipulse-vis-ind6": {"from": "now-3h", "to": "now"}}
    panneaux, references = [], []
    for i, visuel in enumerate(visuels):
        x, y, w, h = disposition[visuel["id"]]
        nom = f"panel_{i}"
        reglages = {"timeRange": periodes[visuel["id"]]} if visuel["id"] in periodes else {}
        panneaux.append({
            "version": "8.19.0", "type": "visualization", "panelIndex": nom, "panelRefName": nom,
            "gridData": {"x": x, "y": y, "w": w, "h": h, "i": nom}, "embeddableConfig": reglages,
        })  # fmt: skip
        references.append({"name": nom, "type": "visualization", "id": visuel["id"]})
    return {
        "id": ID_TABLEAU,
        "type": "dashboard",
        "attributes": {
            "title": "WikiPulse : activité de Wikipédia",
            "description": "Q1 : activité comparée à l'habitude · Q2 : pages modifiées en masse · Q3 : langue, heure, support",
            "panelsJSON": json.dumps(panneaux),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
            "timeRestore": True,
            "timeFrom": "now-1h",
            "timeTo": "now",
            "refreshInterval": {"pause": False, "value": 30000},  # toutes les 30 s
            "version": 1,
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})
            },
        },
        "references": references,
    }


def objets():
    visuels = visualisations()
    return [*vues_de_donnees(), *visuels, tableau_de_bord(visuels)]


def main(argv=None):
    analyseur = argparse.ArgumentParser(description="Génère l'export du tableau de bord Kibana.")
    analyseur.add_argument("--sortie", type=Path, default=SORTIE)
    sortie = analyseur.parse_args(argv).sortie
    if charger_config().groupe and sortie == SORTIE:
        analyseur.error("avec GROUPE, préciser --sortie : le fichier versionné garde les noms locaux")
    lignes = [json.dumps(o, ensure_ascii=False, sort_keys=True) for o in objets()]
    sortie.write_text("\n".join(lignes) + "\n", encoding="utf-8")
    print(f"{len(lignes)} objets écrits dans {sortie}")


if __name__ == "__main__":
    main()
