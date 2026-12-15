# Traitement des données personnelles (paragraphe pour le rapport, #16)

Le champ `user` d'EventStreams contient un pseudonyme ou une adresse IP, données personnelles au
sens de la loi sénégalaise n° 2008-12. Le producteur le remplace par une empreinte HMAC-SHA256
(clé secrète `PSEUDO_SALT`, hors du dépôt) avant l'envoi dans Kafka. Le flux brut n'existe que dans
la zone bronze, à accès restreint et purgée après 30 jours.

La zone silver ne garde que `user_hash`, calculé avec le même module : les analyses par contributeur
restent possibles sans connaître son nom. Comme les titres des pages utilisateur et de discussion
contiennent ce nom, le titre n'est conservé que pour les articles (namespace 0). Les commentaires de
modification ne sont pas repris, et la quarantaine ne conserve aucune ligne brute.

Il s'agit d'une pseudonymisation et non d'une anonymisation : le détenteur de la clé peut vérifier
qu'un nom donné correspond à une empreinte.
