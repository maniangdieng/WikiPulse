# Méthodologie de travail — Groupe 3, thème T3

Ce document décrit comment l'équipe WikiPulse organise et trace son travail. Il s'adresse à
l'enseignante et à toute personne qui veut vérifier la contribution de chaque membre. Les règles
détaillées que l'équipe s'engage à respecter sont dans [`CONTRIBUTING.md`](../CONTRIBUTING.md).

## 1. Principes

1. **Tout passe par GitHub.** Chaque tâche est une issue, chaque changement de code est une pull
   request (PR) liée à une issue, chaque PR est relue par un autre membre avant d'être fusionnée.
2. **Rien n'est supprimé.** Une issue abandonnée est fermée avec le motif « not planned » et un
   commentaire, jamais supprimée. Les PR fermées restent consultables. L'historique de `main` n'est
   jamais réécrit.
3. **L'historique Git reflète le travail réel.** Chacun commite sous sa propre identité ; la fusion
   en *squash* conserve l'auteur de la PR comme auteur du commit sur `main`.

## 2. Organisation Scrum

| Élément Scrum | Mise en œuvre |
|---|---|
| Product backlog | Les [issues](https://github.com/maniangdieng/WikiPulse/issues) du dépôt, rédigées à partir de la fiche de cadrage |
| Sprints | 3 [milestones](https://github.com/maniangdieng/WikiPulse/milestones) : Fondations, Pipelines batch et temps réel, Orchestration/restitution/rendu |
| Scrum Master | Maniang DIENG, responsable de l'intégration |
| Daily | Asynchrone, chaque matin : fait hier / prévu aujourd'hui / blocages |
| Revue de sprint | Démonstration de ce qui fonctionne en fin de sprint |
| Rétrospective | Après chaque revue ; les actions retenues deviennent des issues `organisation` |

Chaque issue contient : le contexte (étape du sujet concernée), la liste des tâches, des
**critères d'acceptation vérifiables**, les dépendances et le responsable. Les labels `etape-1` à
`etape-9` relient chaque issue à une étape du sujet, donc à une rubrique du barème.

### Répartition des rôles

| Membre | Responsabilités | Étapes |
|---|---|---|
| Maniang DIENG | Intégration, infrastructure Docker, HDFS, CI, proxy HTTPS, sécurité, déploiement, `verify.sh`, `GRADING.md` | 9, déploiement |
| Awa Yombé MANE | Ingestion batch, producteur Kafka, DAG Airflow, contrôles qualité | 1, 2, 7 |
| Yaya DRAME | Tables Iceberg, jobs PySpark, pseudonymisation, schéma en étoile, SQL, MapReduce vs Spark, tests | 3, 4 |
| Mame Diarra DRAME | Streaming, indicateurs croisés, Elasticsearch, Kibana, API | 5, 6, 8 |

## 3. Cycle de vie d'une tâche

```
Issue (backlog) ─► assignation ─► branche <type>/<n°>-<desc> ─► commits ─► Pull Request (Closes #n)
      ─► review par un autre membre ─► corrections ─► approbation ─► Squash and merge ─► issue fermée
```

- Les branches partent de `main` à jour et vivent peu de temps.
- Les commits suivent le format *Conventional Commits* en français (`feat(ingestion): …`).
- Chaque PR suit un modèle : issue liée, description, commandes de test, checklist de l'auteur.

## 4. Revue de code et protection de `main`

La branche `main` est protégée par GitHub, avec les règles suivantes, appliquées **à tous, y
compris aux administrateurs** :

| Règle | Effet |
|---|---|
| Pull request obligatoire | Aucun push direct sur `main` |
| 1 approbation requise | Un autre membre doit approuver ; l'auteur ne peut pas s'approuver |
| Approbations périmées annulées | Tout nouveau commit après approbation exige une nouvelle review |
| Approbation du dernier push | Le dernier push doit être approuvé par quelqu'un d'autre que son auteur |
| Conversations résolues | Toute remarque de review doit être traitée avant la fusion |
| Historique linéaire | Fusion en *squash* uniquement |
| Force push et suppression interdits | L'historique de `main` ne peut pas être réécrit |

Le relecteur exécute les commandes de test de la PR et vérifie les critères d'acceptation, l'absence
de secret et de donnée personnelle en clair, et le respect du profil léger (limites mémoire, images
arm64). Une rotation des relecteurs répartit les reviews entre les membres.

## 5. Definition of Done

Une issue est terminée lorsque ses critères d'acceptation sont remplis, que le code est fusionné via
une PR approuvée, que les tests passent, que `docker compose up -d` fonctionne toujours et que la
documentation est à jour (détail : `CONTRIBUTING.md` §7).

## 6. Usage des outils d'IA

L'usage d'assistants d'IA est autorisé par le sujet et encadré par `CONTRIBUTING.md` §8 et
[`AGENTS.md`](../AGENTS.md) : chaque membre reste l'auteur responsable de son code et doit pouvoir
l'expliquer ; les usages sont déclarés dans l'**annexe E du rapport** (outils, parties concernées,
vérifications effectuées).

## 7. Où vérifier notre travail

| Ce que l'on veut vérifier | Où le trouver |
|---|---|
| Backlog et avancement par sprint | Onglet *Issues* et page *Milestones* |
| Tâches d'un membre | Issues filtrées par responsable (`assignee:<login>`) |
| Reviews effectuées et discussions | Onglet *Pull requests* → filtre *Closed* → onglet *Files changed* / *Conversation* de chaque PR |
| Contribution de chaque membre | *Insights* → *Contributors*, et `git log --format='%an %s'` |
| Règles de protection | Ce document §4 (paramètres visibles par les administrateurs dans *Settings* → *Branches*) |
| Planning prévu et réel, répartition signée | Chapitre 12 du rapport |
