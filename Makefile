# Même mode de lancement que le mini-project du professeur.
unexport PWD
.DEFAULT_GOAL := help
COMPOSE := docker compose --env-file .env -f infra/docker-compose.yml

.PHONY: help pull up build up-local down logs ps reset bronze
help:
	@echo "pull | up | build | up-local | down | logs | ps | bronze | reset"

pull:
	$(COMPOSE) pull

up:
	$(COMPOSE) up --no-build --pull always --wait --wait-timeout 300 -d

build:
	$(COMPOSE) build

up-local: build
	$(COMPOSE) up --no-build --pull never --wait --wait-timeout 300 -d

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

ps:
	$(COMPOSE) ps -a

bronze:
	$(COMPOSE) exec namenode hdfs dfs -ls -R /bronze

reset:
	@powershell.exe -NoProfile -Command "$$a = Read-Host 'Supprimer les volumes et toutes les donnees ? Tapez yes'; if ($$a -ne 'yes') { exit 1 }"
	$(COMPOSE) down -v
