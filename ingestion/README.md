# ingestion/ — collecte des données sources

| Fichier prévu | Rôle | Issue | Responsable |
|---|---|---|---|
| `collecteur_eventstreams.py` | Collecte immédiate du flux brut en fichiers horaires `jsonl.gz` | #42 | @ashura-mane |
| `producer.py` | Producteur Kafka : pseudonymise puis publie dans `wiki.recentchange` ; écrit le brut en bronze | #13 | @ashura-mane |
| `pageviews.py` | Téléchargement des pageviews d'une date vers HDFS bronze (MD5, idempotent) | #11 | @ashura-mane |

- **Produit** : `/datalake/bronze/…` et le topic `wiki.recentchange`, aux formats de `docs/conventions.md` §3-4.
- Utiliser `common.config` (chemins, topic) et `common.logs` (journaux sans pseudonyme).
- Dépendances propres dans `ingestion/requirements.txt` (versions figées).
