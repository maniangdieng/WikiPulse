# dashboard/ — tableau de bord Kibana (#28, @MameDiarra-D)

| Fichier | Rôle |
|---|---|
| `kibana_export.ndjson` | 3 vues de données, 10 visualisations, 1 tableau de bord (généré, versionné) |
| `generer_export.py` | génère le fichier ci-dessus : `python dashboard/generer_export.py` |
| `importer.sh` | crée le rôle `wikipulse_lecteur`, le compte `correcteur` (lecture seule) et importe le tableau |
| `exporter.sh` | exporte le tableau réglé dans Kibana vers `kibana_export.local.ndjson` (non suivi par Git) |

## Remettre en route sur une machine vierge

```bash
make up PROFILS=restitution                 # Elasticsearch + Kibana
bash serving/installer_modeles.sh           # modèles d'index (#24)
bash dashboard/importer.sh                  # compte correcteur + tableau de bord
```

Puis ouvrir `http://localhost:5601/app/dashboards` (en production : `https://<domaine>/dashboard`).
Le mot de passe du compte `correcteur` est `KIBANA_GRADER_PASSWORD` dans `.env` ; il est transmis dans l'annexe
confidentielle du rapport.

## Sur le serveur DataPulse (espace `g3`)

```bash
GROUPE=g3 KIBANA_USER=g3eM KIBANA_PASSWORD=... bash dashboard/importer.sh
```

Les vues de données lisent alors `g3-temps-reel`, `g3-croise` et `g3-batch`. Aucun rôle ni compte n'est
créé (pas de droits d'administration). Ajouter `KIBANA_INSECURE=1` seulement si curl refuse le certificat.

## Contenu, par question métier (fiche de cadrage)

| Question | Visualisations | Index |
|---|---|---|
| 1. Plus ou moins actif que d'habitude ? | 1 modifications par minute · 4 écart à la moyenne historique (+ référence utilisée et jours d'historique) · 6 intensité éditoriale | temps-reel, croise |
| 2. Quels articles en masse, déjà lus ou nouveaux ? | 3 top 10 des pages sur 15 min · 5 pages et vues moyennes par jour · 2 robots et humains | temps-reel, croise |
| 3. Langue, heure, support ? | 7 top 20 des articles · 8 desktop / mobile-web · 9 carte de chaleur heure × jour | batch |

- Période par défaut : 1 heure, rafraîchissement automatique toutes les **30 s** (critère « ≤ 60 s » du sujet).
- Les vues de données du temps réel utilisent `fenetre_debut` comme champ de temps. Celle des indicateurs batch n'en a
  pas : ces indicateurs portent sur novembre et ne dépendent pas de la période choisie.
- Indicateurs 1, 4 et 6 : filtre `fenetre_fin <= now`. La minute en cours (indicateur 1 et 4) et la dernière heure
  en cours (indicateur 6) sont encore incomplètes : on n'affiche que les fenêtres terminées, ce qui évite un
  faux creux à droite des courbes.
- Tableaux 3 et 5 : requête sur la fenêtre de 15 min qui a commencé il y a 13 à 16 minutes (la fenêtre glissante
  qui couvre « maintenant »), valeur `max` par page. Vue vide dans le tableau 5 : page absente de l'historique.
- Aucun identifiant d'utilisateur : les index ne contiennent que des comptages
  (testé dans `tests/test_dashboard_export.py`).

## État de validation

Le fichier est **généré par script** et testé contre les mappings (champs existants, 9 indicateurs, rafraîchissement 30 s),
mais l'affichage réel dans Kibana 8.19 se vérifie en l'important sur la plateforme avec des données :
si une visualisation s'affiche mal, essayer le réglage dans Kibana, le lire avec `exporter.sh`, le reporter dans
`generer_export.py`, puis relancer ce script et `importer.sh`.
Les captures horodatées commentées du chapitre 8 se prennent à ce moment-là.
