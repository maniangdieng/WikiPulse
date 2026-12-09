# Retour de l'enseignante sur la fiche de cadrage et décisions de l'équipe

- Fiche v1 envoyée le 04/12/2026 : [`fiche-cadrage-G3-T3.pdf`](fiche-cadrage-G3-T3.pdf)
- Retour reçu le 08/12/2026
- Fiche v2 corrigée : [`fiche-cadrage-G3-T3-v2.pdf`](fiche-cadrage-G3-T3-v2.pdf)
- Suivi : issue #41

## Points à corriger ou préciser

| # | Point soulevé | Décision de l'équipe | Issues |
|---|---|---|---|
| 1 | **Historique de l'indicateur 4.** La moyenne « même heure, même jour de semaine » vient de notre archive du flux, qui n'existe que depuis le démarrage de la collecte. Il faut au moins deux semaines d'archive avant le rendu. | La collecte démarre **immédiatement** avec un collecteur autonome, sans attendre Kafka. Il écrit des fichiers horaires `jsonl.gz`, reprend après coupure avec `Last-Event-ID` et journalise les coupures. Tant qu'un jour de semaine a moins de deux occurrences, l'indicateur utilise en repli la même heure tous jours confondus, et le tableau de bord affiche la référence utilisée. | #42, #23, #12, #16 |
| 2 | **Données personnelles dans Kafka.** Pseudonymes et IP circuleraient en clair dans le topic, visibles dans Kafdrop par le compte correcteur. | **Pseudonymisation dès le producteur** : `user` est remplacé par `user_hash` (HMAC-SHA256 avec une clé secrète) avant l'envoi dans Kafka. Le brut n'existe que dans l'archive bronze écrite par le producteur, avec un accès restreint et une rétention de 30 jours. Nous avons écarté l'option « restreindre Kafdrop » parce que Kafdrop n'a pas de contrôle d'accès par message. Ce choix sera documenté au chapitre 5 du rapport. | #13, #16, #14 |
| 3 | **Charge de calcul.** Environ un milliard de lignes sur 2 OCPU. | Mesure de la durée de traitement d'une journée en semaine 2. Si elle dépasse quelques heures, la période passe à 14 jours (1er–14 novembre). La période est paramétrable dans l'ingestion. | #43, #11 |
| 4 | **Mémoire.** Kibana dépasse souvent 0,5 Go. | Plafond de Kibana porté à 1 Go et budget complet révisé : 10,2 Go de plafonds, plus environ 0,6 Go pour le système. Il sera vérifié avec `docker stats` dans le cas le plus chargé. | #7, #8 |
| 5 | **Forme.** Accents et coquilles. | Relecture complète de la fiche v2, et relecture croisée du rapport final. | #41, #34 |

## Réponses de l'enseignante à nos questions

| Question | Réponse | Conséquence |
|---|---|---|
| Bronze en clair, accès restreint, rétention de 30 jours ? | **Oui**, conforme au sujet. | Documenter la rétention et les droits d'accès dans le rapport (#12). |
| Silver limité à 7 Wikipédias ? | **Oui**, si bronze garde l'intégralité et que le volume batch est compté sur le brut. | Le volume annoncé dans le rapport est celui de bronze (#11, #15). |
| Rejouer l'archive bronze si le flux passe sous 10 évt/s ? | **Oui**, comme secours automatique, journalisé et décrit dans le rapport. | Ajouté au producteur (#13). |

## Nouveau parcours du champ `user`

```
EventStreams ──► producteur ──┬─► archive bronze (brut, accès restreint, 30 jours)
                              └─► Kafka : user_hash uniquement ──► silver / gold / Elasticsearch / Kibana
```
