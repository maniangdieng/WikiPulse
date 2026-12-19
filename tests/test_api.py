"""Tests des routes de l'API avec un faux Elasticsearch (aucun service nécessaire)."""

import pytest
from fastapi.testclient import TestClient

from api.main import app, get_client


class FauxElasticsearch:
    """Garde les requêtes reçues et renvoie des réponses préparées, dans l'ordre."""

    def __init__(self, reponses=(), statut="green", panne=False):
        self.reponses = list(reponses)
        self.requetes = []
        self.statut = statut
        self.panne = panne
        self.cluster = self

    def health(self):
        if self.panne:
            raise ConnectionError("ES éteint")
        return {"status": self.statut}

    def search(self, **requete):
        if self.panne:
            raise ConnectionError("ES éteint")
        self.requetes.append(requete)
        return self.reponses.pop(0)


def hits(*sources):
    return {"hits": {"hits": [{"_source": s} for s in sources]}}


@pytest.fixture
def appeler():
    def _appeler(faux, url):
        app.dependency_overrides[get_client] = lambda: faux
        try:
            return TestClient(app).get(url)
        finally:
            app.dependency_overrides.clear()

    return _appeler


def test_health_ok(appeler):
    reponse = appeler(FauxElasticsearch(statut="yellow"), "/health")
    assert reponse.status_code == 200
    assert reponse.json() == {"statut": "ok", "elasticsearch": "yellow"}


def test_health_503_si_es_rouge_ou_injoignable(appeler):
    assert appeler(FauxElasticsearch(statut="red"), "/health").status_code == 503
    assert appeler(FauxElasticsearch(panne=True), "/health").status_code == 503


def test_ind1_filtre_wiki_et_duree(appeler):
    ligne = {"wiki": "frwiki", "fenetre_debut": "2026-12-18T10:00:00Z", "nb_modifications": 7}
    faux = FauxElasticsearch([hits(ligne)])

    reponse = appeler(faux, "/indicateurs/modifications-par-minute?wiki=frwiki&minutes=30")

    assert reponse.status_code == 200
    assert reponse.json() == {"indicateur": "ind1", "resultats": [ligne]}
    filtres = faux.requetes[0]["query"]["bool"]["filter"]
    assert {"term": {"indicateur": "ind1"}} in filtres
    assert {"term": {"wiki": "frwiki"}} in filtres
    assert {"range": {"fenetre_debut": {"gte": "now-30m"}}} in filtres


def test_ind1_ne_coupe_pas_les_resultats_au_maximum_de_duree(appeler):
    faux = FauxElasticsearch([hits()])

    appeler(faux, "/indicateurs/modifications-par-minute?minutes=240")

    # 240 minutes x 7 wikis suivis = 1 680 lignes : la taille demandée doit tout contenir
    assert faux.requetes[0]["size"] >= 240 * 7


def test_ind1_refuse_un_wiki_invalide_et_une_duree_trop_longue(appeler):
    faux = FauxElasticsearch()
    assert appeler(faux, "/indicateurs/modifications-par-minute?wiki=FR;DROP").status_code == 422
    assert appeler(faux, "/indicateurs/modifications-par-minute?minutes=9999").status_code == 422


def test_ind2_renvoie_la_derniere_fenetre_de_chaque_wiki(appeler):
    ligne = {"wiki": "enwiki", "nb_total": 10, "nb_bots": 4, "nb_humains": 6, "part_bots": 0.4}
    agg = {"aggregations": {"par_wiki": {"buckets": [{"derniere": hits(ligne)}]}}}

    reponse = appeler(FauxElasticsearch([agg]), "/indicateurs/part-bots")

    assert reponse.json() == {"indicateur": "ind2", "resultats": [ligne]}


def test_ind2_sans_index_renvoie_une_liste_vide(appeler):
    # Réponse réelle d'Elasticsearch quand l'alias n'a aucun index : pas de clé « aggregations »
    reponse = appeler(FauxElasticsearch([hits()]), "/indicateurs/part-bots")
    assert reponse.status_code == 200
    assert reponse.json() == {"indicateur": "ind2", "resultats": []}


def test_ind3_classe_la_fenetre_qui_couvre_15_minutes(appeler):
    top = [
        {"titre": "Paris", "nb_modifications": 9},
        {"titre": "Dakar", "nb_modifications": 4},
    ]
    faux = FauxElasticsearch([hits({"fenetre_debut": "2026-12-18T10:20:00Z"}), hits(*top)])

    reponse = appeler(faux, "/indicateurs/pages-top?wiki=frwiki&limite=2")

    corps = reponse.json()
    assert corps["fenetre_debut"] == "2026-12-18T10:06:00Z"  # 10:20 - 14 min
    assert corps["resultats"] == top
    assert faux.requetes[1]["sort"] == [{"nb_modifications": "desc"}]
    assert faux.requetes[1]["size"] == 2


def test_ind3_sans_donnees_renvoie_une_liste_vide(appeler):
    reponse = appeler(FauxElasticsearch([hits()]), "/indicateurs/pages-top?wiki=frwiki")
    assert reponse.status_code == 200
    assert reponse.json()["resultats"] == []


def test_es_en_panne_donne_503(appeler):
    reponse = appeler(FauxElasticsearch(panne=True), "/indicateurs/part-bots")
    assert reponse.status_code == 503


def test_client_sans_nouvelle_tentative_pour_un_503_rapide(monkeypatch):
    recu = {}
    monkeypatch.setenv("ELASTIC_PASSWORD", "x")
    monkeypatch.setattr("api.main.Elasticsearch", lambda *args, **kwargs: recu.update(kwargs))

    get_client()

    assert recu["max_retries"] == 0
    assert recu["request_timeout"] <= 5


def test_documentation_openapi_disponible(appeler):
    assert appeler(FauxElasticsearch(), "/openapi.json").status_code == 200
    assert appeler(FauxElasticsearch(), "/docs").status_code == 200
