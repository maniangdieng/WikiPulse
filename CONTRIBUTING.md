# Contrat d'équipe — WikiPulse (Groupe 3, thème T3)

Ce document est **le contrat de travail de l'équipe**. Chaque membre le lit en entier avant
sa première contribution et s'engage à le respecter. Il s'applique à tout le monde, y compris
au responsable de l'intégration, et à tout code produit avec l'aide d'un outil d'IA.

> Référence fonctionnelle : [`docs/fiche-cadrage-G3-T3-v2.pdf`](docs/fiche-cadrage-G3-T3-v2.pdf)
> (corrigée après le retour de l'enseignante, voir [`docs/retour-cadrage.md`](docs/retour-cadrage.md)).
> En cas de doute sur *quoi* faire, la fiche de cadrage et le sujet font foi ; en cas de doute
> sur *comment* le faire, ce contrat fait foi.

---

## 1. L'équipe et les rôles

| Membre | GitHub | Rôle principal | Étapes du sujet |
|---|---|---|---|
| Maniang DIENG | @maniangdieng | **Responsable de l'intégration** (Scrum Master), infra Docker, HDFS, Caddy/HTTPS, sécurité, déploiement Oracle Cloud, `verify.sh`, CI, `GRADING.md` | 9, déploiement |
| Awa Yombé MANE | @ashura-mane | Ingestion batch pageviews → HDFS bronze, producteur Kafka EventStreams, DAG Airflow et contrôles qualité | 1, 2, 7 |
| Yaya DRAME | @Yahyadrame | Tables Iceberg bronze/silver/gold, jobs PySpark, quarantaine, pseudonymisation, schéma en étoile, SQL, MapReduce vs Spark, tests pytest | 3, 4 |
| Mame Diarra DRAME | @MameDiarra-D | Spark Structured Streaming, indicateurs croisés, Elasticsearch, Kibana, API FastAPI | 5, 6, 8 |

Le **Product Owner** est l'équipe entière, arbitrée par le responsable de l'intégration :
il tranche les priorités quand il y a désaccord.

---

## 2. Organisation Scrum

- **Sprints** = milestones GitHub (`Sprint 1`, `Sprint 2`, `Sprint 3`). Une issue appartient à
  un seul sprint.
- **Backlog** = la liste des issues ouvertes. Toute tâche passe par une issue : *pas d'issue,
  pas de code*.
- **Daily** (asynchrone, groupe WhatsApp ou équivalent, avant 10 h) : chacun écrit trois lignes :
  *hier j'ai fait… / aujourd'hui je fais… / je suis bloqué par…*
- **Revue de sprint** (fin de chaque sprint) : démonstration de ce qui marche, en local ou en ligne.
- **Rétrospective** (juste après) : ce qui a marché, ce qui a coincé, une action d'amélioration
  notée dans une issue `organisation`.

### Cycle de vie d'une issue

1. L'issue est créée avec le modèle « Tâche » (contexte, travail à faire, critères d'acceptation).
2. Le membre responsable **s'assigne** l'issue avant de commencer (ou la prend dans le backlog
   s'il n'y a pas de responsable, après avoir prévenu l'équipe).
3. Il crée une branche, code, ouvre une PR liée à l'issue.
4. Un autre membre fait la review.
5. Après approbation, l'auteur fusionne : l'issue se ferme automatiquement grâce à `Closes #n`.

### Conservation de l'historique

**On ne supprime jamais une issue, une PR ou un commentaire** : c'est la preuve de notre travail
pour l'enseignante (rubrique R13). Une issue abandonnée ou en double est **fermée** avec le motif
*Close as not planned* et un commentaire qui explique pourquoi. Une PR abandonnée est fermée sans
fusion, avec un commentaire.

### Labels

| Label | Sens |
|---|---|
| `etape-1` … `etape-9` | Étape du sujet concernée (et donc rubrique du barème) |
| `infra`, `deploiement`, `rapport`, `organisation`, `bonus` | Domaine hors étapes |
| `priorite-haute` | Bloque d'autres tâches : à traiter en premier |
| `bloque` | En attente d'autre chose (le dire dans un commentaire) |
| `bug` | Comportement incorrect constaté |

---

## 3. Branches

- `main` est **protégée** : aucun push direct, aucune fusion sans PR approuvée, aucun
  `push --force`, aucune suppression. La règle s'applique aussi aux administrateurs.
- Une branche par issue, créée depuis un `main` à jour :

  ```bash
  git switch main && git pull
  git switch -c <type>/<n°issue>-<description-courte>
  # exemples :
  #   feat/12-producteur-kafka
  #   fix/31-watermark-streaming
  #   docs/40-chapitre-ingestion
  ```

  Types : `feat`, `fix`, `docs`, `test`, `refactor`, `chore`, `ci`.
- Une branche vit **peu de temps** (idéalement moins de 3 jours). Si elle prend du retard sur
  `main`, faites `git pull --rebase origin main` sur votre branche avant de demander la review.

---

## 4. Commits

Format *Conventional Commits*, en français, à l'impératif :

```
<type>(<portée>): <résumé en moins de 72 caractères>

<corps facultatif : pourquoi ce changement, pas comment>

Refs #<n°issue>
```

Exemples : `feat(ingestion): télécharger les pageviews d'une date avec contrôle MD5`,
`fix(streaming): corriger le watermark à 10 minutes`.

Règles :

- Un commit = un changement cohérent. Pas de commit « wip », « test », « update » dans une PR
  prête pour review (nettoyez avec `git rebase -i` si besoin, *avant* la review).
- **Votre propre identité Git uniquement.** Vérifiez `git config user.name` et
  `git config user.email` : l'historique Git sert à mesurer la contribution individuelle
  (le sujet prévoit ±3 points sur la note individuelle en cas d'écart).
- **Aucune ligne de co-auteur ou de signature d'outil** (`Co-Authored-By: …`, « Generated with … »,
  « Made with … ») dans les commits, PR, issues ou commentaires. Voir §8.

---

## 5. Pull requests

1. Ouvrez la PR dès que possible, en **brouillon** (*Draft*) si elle n'est pas finie.
2. Remplissez **entièrement** le modèle de PR. Le lien `Closes #n` est obligatoire.
3. Une PR fait **une chose** et reste petite (cible : moins de 400 lignes modifiées hors
   fichiers générés). Une grosse tâche se découpe en plusieurs PR.
4. Passez la PR en « Ready for review » et demandez un relecteur (*Reviewers*).
5. Conditions de fusion, vérifiées par GitHub :
   - **au moins 1 approbation** d'un autre membre (on ne s'approuve jamais soi-même) ;
   - toutes les conversations résolues ;
   - une nouvelle modification après approbation **annule l'approbation** : il faut une nouvelle review ;
   - la CI au vert (dès qu'elle existe).
6. Fusion en **Squash and merge** par l'auteur de la PR ; la branche est supprimée automatiquement.

---

## 6. Reviews

La review est un travail à part entière : elle compte dans la rubrique R13 (organisation).

- **Délai** : une review demandée est faite sous **24 heures**. Si vous ne pouvez pas, dites-le
  dans la PR pour qu'un autre membre la prenne.
- **Rotation** : évitez de toujours relire la même personne. Le relecteur par défaut est le membre
  suivant dans cet ordre : Maniang → Awa → Yaya → Mame Diarra → Maniang.
- **Ce que le relecteur vérifie** :
  - le code fait ce que demande l'issue (critères d'acceptation cochés) ;
  - il tourne : le relecteur **lance** les commandes de test indiquées dans la PR ;
  - aucun secret, aucun mot de passe, aucun fichier de données, aucun `.env` ;
  - aucun pseudonyme Wikipédia en clair au-delà de la zone bronze ;
  - les limites mémoire et la compatibilité arm64 sont respectées (profil léger) ;
  - le code est compréhensible, et l'auteur sait l'expliquer.
- **Verdicts** : *Approve* (bon pour fusion), *Request changes* (bloquant, en disant précisément quoi
  corriger), *Comment* (remarque non bloquante). Préfixez les remarques mineures par `nit:`.
- On critique le code, jamais la personne.

---

## 7. Definition of Done

Une issue est **terminée** seulement si :

- [ ] tous ses critères d'acceptation sont remplis ;
- [ ] le code est fusionné dans `main` via une PR approuvée ;
- [ ] les tests associés passent (`pytest tests/` pour le code PySpark) ;
- [ ] `docker compose up -d` fonctionne toujours sur une machine vierge ;
- [ ] la documentation est à jour (README, `.env.example`, commentaires utiles) ;
- [ ] les éléments nécessaires au rapport (captures horodatées, mesures, choix justifiés) sont
      déposés dans `docs/rapport/` ou dans un commentaire de l'issue.

---

## 8. Règles sur l'usage des outils d'IA

L'usage d'assistants d'IA est **autorisé** par le sujet pour l'aide au code et à la rédaction.
Il est encadré ainsi :

1. **Vous êtes l'auteur et le seul responsable** de ce que vous poussez. Le sujet précise que
   *chaque membre doit pouvoir expliquer tout le code du dépôt* ; l'enseignante peut demander une
   explication écrite ou en visioconférence. Ne poussez jamais une ligne que vous ne comprenez pas.
2. **Aucune mention d'un outil d'IA comme auteur, co-auteur ou contributeur dans le dépôt** :
   - pas de trailer `Co-Authored-By:` vers un assistant ;
   - pas de mention « Generated with / Made with / Written by <outil> » dans les commits, PR,
     issues, commentaires ou fichiers ;
   - pas de compte de bot ou d'agent ajouté comme collaborateur.

   Désactivez la signature automatique dans votre outil (paramètre *attribution*,
   *co-author* ou équivalent) **avant** de l'utiliser sur ce dépôt. Une PR qui en contient
   est refusée en review jusqu'à correction de l'historique.
3. **Déclaration obligatoire, hors du dépôt** : le sujet exige une **annexe E du rapport**
   (outils utilisés, parties concernées, vérifications effectuées). Un usage non déclaré est
   traité comme du plagiat. Chacun tient donc ses propres notes et les transmet au responsable de
   l'intégration pour la rédaction de l'annexe E. La déclaration se fait **dans le rapport, pas dans
   l'historique Git**.
4. **Vérifiez tout** : exécutez le code, lisez la documentation officielle des versions qu'on
   utilise (Spark, Iceberg, Kafka, Airflow, Elasticsearch). Les assistants inventent parfois des
   options ou mélangent les versions.
5. **Ne collez jamais dans un outil d'IA** : le contenu du `.env`, des mots de passe, des jetons,
   le sel de pseudonymisation, ou des extraits du flux contenant des pseudonymes en clair.
6. **Code extérieur** : tout code repris d'Internet ou d'un dépôt est cité en commentaire (source et
   licence). Le plagiat ramène la rubrique concernée à 0.
7. **Configuration des assistants** : le fichier [`AGENTS.md`](AGENTS.md) contient les consignes à
   donner à votre assistant. Faites-le lire en début de session.

---

## 9. Secrets et données

- **Jamais de secret dans Git**, même supprimé ensuite : il reste dans l'historique (pénalité de
  −2 points). Les variables vont dans `.env` (ignoré par Git) ; `.env.example` liste les noms avec
  des valeurs factices.
- Si un secret est poussé par erreur : prévenez immédiatement le responsable de l'intégration et
  changez le secret. Ne tentez pas seul de réécrire l'historique de `main`.
- **Aucun fichier de données** dans Git (`.gz`, `.parquet`, `.json` volumineux, exports
  Elasticsearch…). Les données se téléchargent par script.
- Pseudonymisation : le champ `user` du flux est haché (SHA-256 + sel) **dès le producteur**,
  avant Kafka ; le brut n'existe que dans l'archive bronze.
  La zone bronze n'est jamais exposée. Le tableau de bord n'affiche que des comptages.

---

## 10. Contraintes techniques communes

- **Profil léger** : tout doit tenir dans 2 OCPU et 12 Go de RAM (moins de 11 Go mesurés avec
  `docker stats`). Chaque service a un `mem_limit`.
- **Images arm64** (Oracle Cloud Ampere A1) : vérifiez qu'une image existe en `linux/arm64`
  avant de l'adopter.
- `restart: unless-stopped` sur tous les conteneurs.
- Versions **figées** : pas de tag `latest`, dépendances Python avec version (`requirements.txt`).
- **Reproductibilité** : `git clone` puis `docker compose up -d` doivent suffire.
- Langue : code (noms de variables, fonctions) en anglais ou en français, mais cohérent dans un
  même module ; commentaires, documentation et messages de commit en français.

---

## 11. Communication et blocages

- Une question technique → commentaire dans l'issue concernée (elle reste tracée).
- Bloqué plus d'une demi-journée → label `bloque` + message dans le groupe.
- Une question pour l'enseignante → elle est posée sur Google Classroom, par le responsable de
  l'intégration, après accord de l'équipe.

---

## 12. Engagement

En contribuant à ce dépôt, chaque membre accepte ce contrat. Toute modification du contrat se fait
par PR et doit être approuvée par **tous** les membres.

| Membre | Lu et accepté (date) |
|---|---|
| Maniang DIENG | 11/12/2026 |
| Awa Yombé MANE | 07/12/2026 |
| Yaya DRAME | |
| Mame Diarra DRAME | |

> Pour signer : ouvrez une PR qui ajoute la date sur votre ligne (issue « Signer le contrat d'équipe »).
