# Producteur Kafka sur DataPulse (#96)

Le serveur démarre `ingestion/producer.py` dans `producer-g3`. Le producteur
autonome utilise `confluent-kafka` et `requests`, sans Spark ni archive brute.
Le collecteur local garde son archive horaire et utilise désormais le même
client Kafka ; il refuse l'archivage lorsque `GROUPE` est renseigné.

Les valeurs `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC` et `HASH_SALT` sont lues via
`common.config`. Sur DataPulse, `GROUPE=g3` désactive aussi les fichiers locaux
de position et de healthcheck : la reprise SSE s'effectue en mémoire pendant
la vie du processus. Le redémarrage complet ne dispose donc pas d'un
checkpoint persistant.

La file Kafka est limitée à 8 Mio de messages et 5 000 messages en attente.
La mémoire totale dépend aussi de Python, de librdkafka et des connexions.
L'idempotence Kafka protège les retries du client, pas les doublons éventuels
lors d'une reprise SSE depuis un checkpoint antérieur.

## Validation à effectuer

- `python -m pytest tests/test_producer.py tests/test_collecteur_eventstreams.py -q`
- Dans Kafdrop, vérifier que le topic `g3.events` reçoit de nouveaux messages
  pseudonymisés. Ne pas diffuser de données sensibles.
- Sur le serveur, observer `docker stats producer-g3` pendant 10 minutes et noter
  la consommation maximale observée (plafond : 192 Mo).
- En local, vérifier que le collecteur continue son archive en cas de panne Kafka.
