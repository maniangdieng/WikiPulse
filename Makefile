# Commandes courantes. Sous Windows, à lancer dans WSL depuis le dossier du dépôt.
# Profils disponibles : stockage, flux, calcul, orchestration, restitution, exposition, tout

PROFILS ?= stockage
COMPOSE  = COMPOSE_PROFILES=$(PROFILS) docker compose

.PHONY: help env up down ps logs config stats test test-rapide lint verify

help:            ## Affiche cette aide
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-12s %s\n", $$1, $$2}'

env:             ## Crée .env depuis .env.example s'il n'existe pas
	@test -f .env && echo ".env existe déjà" || (cp .env.example .env && echo ".env créé : renseignez les valeurs")

up: env          ## Démarre les services des profils choisis (make up PROFILS=stockage,calcul)
	$(COMPOSE) up -d

down:            ## Arrête tous les services (les volumes sont conservés)
	COMPOSE_PROFILES=tout docker compose down

ps:              ## État des services
	COMPOSE_PROFILES=tout docker compose ps

logs:            ## Journaux (make logs S=namenode)
	COMPOSE_PROFILES=tout docker compose logs -f --tail=100 $(S)

config:          ## Valide la composition complète
	COMPOSE_PROFILES=tout docker compose config --quiet && echo "docker-compose : configuration valide"

stats:           ## Mémoire consommée par conteneur
	docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}"

test:            ## Tous les tests (pytest)
	python -m pytest

test-rapide:     ## Tests sans Spark
	python -m pytest -m "not spark"

lint:            ## Vérification du style (ruff)
	python -m ruff check .

verify:          ## État de la plateforme (issue #30)
	./verify.sh
