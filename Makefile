sync:
	uv sync --all-groups

mypy: sync
	uv run mypy

format: sync
	uv run ruff check --select I --fix .
	uv run ruff format .

format-check: sync
	uv run ruff check --select I .
	uv run ruff format --check .

lint: sync
	uv run ruff check .

lint-fix: sync
	uv run ruff check --fix .

test: sync
	uv run pytest

install-dev: sync
	pre-commit install

# Local dev internal PKI: CA (if absent), one pilot server cert per cluster,
# the Prometheus HTTPS identity, and one client cert per role. Compose mounts
# these as secrets (see deploy/compose.yaml).
PILOT_CLUSTERS ?= tara sophia
PROMETHEUS_DNS ?=  # optional analytics FQDN SANs, space-separated
PROMETHEUS_IP ?=   # optional analytics IP SANs, space-separated
.PHONY: pki  # a pki/ directory exists, so the target must be phony
pki: sync
	uv run pilot-certmanager standard --dir pki $(foreach c,$(PILOT_CLUSTERS),--cluster $(c)) \
		$(foreach d,$(PROMETHEUS_DNS),--prometheus-dns $(d)) \
		$(foreach i,$(PROMETHEUS_IP),--prometheus-ip $(i))
	mkdir -p pki/upstream  # StaticDeployment mTLS sets, mounted by compose
	mkdir -p pki/keycloak  # Keycloak client secrets, mounted into controller-manager
	mkdir -p pki/log-shipping  # private CAs for S3 / ClickHouse, mounted by compose

# The compose shortcuts below read COMPOSE_FILE / COMPOSE_PROJECT_NAME from .env.
# For local dev, .env should contain:
#   COMPOSE_FILE=deploy/compose.yaml:deploy/compose.dev.yaml
#   COMPOSE_PROJECT_NAME=first
# Append :deploy/compose.tunnel.yaml to opt into the SOCKS tunnel.

compose-build:
	docker compose build

db-up:
	docker compose up -d postgres redis

db-down:
	docker compose down postgres redis

# Autogenerate a migration for model changes (needs `make db-up`). Never edit
# an already-applied revision: prod runs them via `make migrate`.
migration: sync
	uv run python scripts/new_migration.py "$(m)"

db-reset:
	@echo "This wipes the DEV database and redis volumes (first_postgres-dev, first_redis-dev)."
	@read -p "Type 'yes' to continue: " c; [ "$$c" = "yes" ] || { echo "Aborted."; exit 1; }
	docker compose down postgres redis
	docker volume rm first_postgres-dev
	docker volume rm first_redis-dev
	docker compose up -d postgres redis migration
	docker compose restart inference-gateway controller-manager

compose-down:
	docker compose down

admin-sdk:  # regenerate the admin console's typed client; no stack needed
	cd packages/admin-console && npm run gen-sdk

.PHONY: minerva-monitoring-check
minerva-monitoring-check:
	python3 scripts/minerva-monitoring.py check

compose-up: minerva-monitoring-check
	docker compose up -d

watch-logs:
	docker compose logs inference-gateway -f --since=1m

# Redis tools run inside the redis container, over the Unix socket the services
# use (deploy/compose.yaml). REDIS_DB is the database in FIRST_REDIS_URL
# (.env.compose, .env.prod).
REDIS_CLI=docker compose exec -it redis redis-cli -s /run/redis/redis.sock
REDIS_DB?=1

# MONITOR is server-wide: it shows every client's commands, on any database.
redis-monitor:
	$(REDIS_CLI) monitor

monitor-redis: redis-monitor

# Interactive redis-cli on the gateway's database.
redis-shell:
	$(REDIS_CLI) -n $(REDIS_DB)

attach-tunnel:
	docker compose logs --no-log-prefix --tail=10 tunnel
	@echo -----------------------------------------------------
	@echo Attaching to tunnel container: press CTRL-X to detach
	@echo -----------------------------------------------------
	docker compose attach --detach-keys="ctrl-x" tunnel

# --- Production ---------------------------------------------------------------

# Log shipping and the analytics Prometheus proxy are part of prod
# (docs/deployment/log-shipping.md, docs/deployment/docker.md).
# V1 retirement: drop deploy/compose.v1-logs.yaml from this line.
PROD_COMPOSE=COMPOSE_PROFILES=log-shipping COMPOSE_FILE=deploy/compose.yaml:deploy/compose.analytics.yaml:deploy/compose.prod.yaml:deploy/compose.v1-logs.yaml

# One-time: create the external prod data volumes. `docker compose down -v`
# refuses to delete external volumes, so prod data survives a full teardown.
prod-init:
	docker volume create postgres_data_prod
	docker volume create redis_data_prod
	docker volume create prometheus_data_prod
	docker volume create prompt_records_prod
	docker volume create vector_data_prod

# Release a new gateway image with no downtime and no lost logs. There is no
# `prod-up`: a plain `up` recreates every replica at once and deletes their logs.
prod-rollout: minerva-monitoring-check
	$(PROD_COMPOSE) ./scripts/prod-rollout.sh

# Complete (or clean up after) an interrupted prod-rollout.
prod-rollout-finish:
	$(PROD_COMPOSE) ./scripts/prod-rollout.sh --finish

prod-down:
	$(PROD_COMPOSE) docker compose down

# Migrations run as the database owner (.env.secret.migration), in the gateway
# image; the services connect as their own roles (docs/deployment/database.md).
migrate:
	./scripts/db-as-owner.sh docker compose run --rm -e FIRST_DB_URL inference-gateway \
		.venv/bin/alembic -c packages/gateway/first_gateway/database/alembic.ini upgrade head

# Set the first_apiserver / first_controller passwords from FIRST_DB_URL in
# .env.secret.gateway / .env.secret.controller. Once, and after changing one.
db-roles:
	./scripts/db-as-owner.sh docker compose run --rm --no-deps \
		-e FIRST_DB_URL -e FIRST_APISERVER_DB_URL -e FIRST_CONTROLLER_DB_URL \
		inference-gateway .venv/bin/python -m first_gateway.database.roles

# --- Backups (safe to run against a live stack; see scripts/README.md) --------

db-backup:
	./scripts/pg-backup.sh

prom-snapshot:
	./scripts/prom-snapshot.sh
