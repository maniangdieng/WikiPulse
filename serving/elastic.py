"""Envoi de documents dans Elasticsearch (streaming, puis load_gold.py)."""

import hashlib

from common.config import charger_config


def fabriquer_id(*valeurs):
    """Identifiant stable : les mêmes valeurs donnent toujours le même _id.

    Si une fenêtre est recalculée ou un lot rejoué, le document est remplacé,
    pas dupliqué.
    """
    texte = "|".join(str(valeur) for valeur in valeurs)
    return hashlib.sha1(texte.encode("utf-8")).hexdigest()


def nom_index(famille, jour):
    """('temps-reel', '2026-12-15T12:01:00Z') -> 'wikipulse-temps-reel-2026.12.15'.

    Le préfixe vient de common.config : g3-temps-reel-… sur le serveur DataPulse (#95).
    """
    return f"{charger_config().alias_es(famille)}-{jour[:10].replace('-', '.')}"


def construire_actions(lignes, famille, cles_id, champ_date="fenetre_debut"):
    """Transforme des lignes (dictionnaires) en actions d'indexation.

    cles_id    : les colonnes qui identifient une ligne, par exemple
                 ("indicateur", "fenetre_debut", "wiki").
    champ_date : la colonne qui donne le jour de l'index (« jour » pour les indicateurs batch).
    """
    actions = []
    for ligne in lignes:
        actions.append(
            {
                "_index": nom_index(famille, ligne[champ_date]),
                "_id": fabriquer_id(*(ligne[cle] for cle in cles_id)),
                "_source": ligne,
            }
        )
    return actions


def creer_client(url):
    """Client Elasticsearch ; compte elastic (ELASTIC_PASSWORD) en local, g3 (ES_PASSWORD) sur le serveur."""
    from elasticsearch import Elasticsearch  # import tardif : le reste marche sans la bibliothèque

    return Elasticsearch(
        url,
        basic_auth=charger_config().identifiants_es(),
        request_timeout=60,
        retry_on_timeout=True,
    )


def envoyer(client, actions):
    """Envoie toutes les actions en une seule requête et renvoie le nombre de documents écrits."""
    from elasticsearch import helpers

    ecrits, _ = helpers.bulk(client, actions)
    return ecrits
