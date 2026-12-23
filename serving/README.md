# serving/ — restitution Elasticsearch (#24, @MameDiarra-D)

Modèle de données : [`docs/rapport/modele-elasticsearch.md`](../docs/rapport/modele-elasticsearch.md)
(chapitre 8 du rapport). Conventions d'index : `docs/conventions.md` §8.

| Fichier | Rôle |
|---|---|
| `templates/temps-reel.json`, `croise.json`, `batch.json` | modèles d'index (un index par jour, alias de lecture, mapping strict) |
| `installer_modeles.sh` | installe les modèles : `bash serving/installer_modeles.sh` |
| `elastic.py` | `_id` déterministes, nom d'index, envoi en masse (streaming et chargement gold) |
| `load_gold.py` | gold → index `wikipulse-batch-*` (7 : `gold.top_pages_jour`, 8 et 9 : schéma en étoile), idempotent |
| `purger_index.py` | rétention : supprime les index quotidiens trop anciens |
| `mesurer_requetes.py` | temps de réponse des requêtes du tableau de bord (critère < 1 s) |

```bash
bash serving/installer_modeles.sh
docker compose exec spark-worker /opt/spark/bin/spark-submit /opt/wikipulse/serving/load_gold.py --date 2026-11-03
python -m serving.purger_index --simuler        # puis sans --simuler (depuis la racine du dépôt)
python -m serving.mesurer_requetes              # code de sortie 1 si une requête dépasse 1 s
```

`load_gold.py` est relancé pour chaque jour par le DAG quotidien (#25). `ELASTIC_PASSWORD` doit être défini dans
l'environnement du worker (déjà le cas dans `infra/spark/compose.yml`).
