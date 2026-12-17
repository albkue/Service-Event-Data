.PHONY: help env up up-core up-streaming up-batch up-warehouse up-orchestration up-monitoring up-all down clean ps logs mongo-status mongo-indexes seed generate dbt-build backup benchmark test test-integration lint

COMPOSE := docker compose
ALL_PROFILES := --profile core --profile streaming --profile batch --profile warehouse --profile orchestration --profile monitoring

help: ## Show available targets
	@echo "Service-Event Data Platform — Make Targets"
	@echo "  make env              Create .env from .env.example if missing"
	@echo "  make up               Start core + streaming + warehouse + monitoring stack"
	@echo "  make up-core          Phase 1: MongoDB 3-node RS + FastAPI"
	@echo "  make up-streaming     Phase 2: Kafka KRaft + Debezium CDC + MinIO + Spark Streaming"
	@echo "  make up-batch         Phase 3: Run Spark Batch Bronze -> Silver -> Gold -> Postgres"
	@echo "  make up-warehouse     Phase 3-4: PostgreSQL + dbt build"
	@echo "  make up-orchestration Phase 5: Apache Airflow"
	@echo "  make up-monitoring    Phase 6: Prometheus + MongoDB Exporter + Grafana"
	@echo "  make up-all           Start every profile (16 GB+ RAM recommended)"
	@echo "  make down             Stop all running services (keeps volumes)"
	@echo "  make clean            Stop all services and wipe local Docker volumes"
	@echo "  make mongo-status     Inspect MongoDB replica set status"
	@echo "  make mongo-indexes    Re-apply idempotent MongoDB indexes"
	@echo "  make seed             Seed reference classes, parts, drivers"
	@echo "  make generate         Generate synthetic service requests & search events"
	@echo "  make dbt-build        Run dbt models and schema tests"
	@echo "  make backup           Run mongodump --oplog backup into ./backups"
	@echo "  make benchmark        Run pre/post-index MongoDB query benchmarks"
	@echo "  make test             Run pytest unit tests"
	@echo "  make test-integration Run integration tests against live stack"
	@echo "  make lint             Run ruff lint checks"

env:
	@if [ ! -f .env ]; then cp .env.example .env && echo "Created .env from .env.example"; else echo ".env already exists"; fi

up: up-core up-streaming up-warehouse up-monitoring

up-core:
	$(COMPOSE) --profile core up -d --build

up-streaming:
	$(COMPOSE) --profile core --profile streaming up -d --build

up-batch:
	$(COMPOSE) --profile batch run --rm spark-batch

up-warehouse:
	$(COMPOSE) --profile warehouse up -d postgres
	$(COMPOSE) --profile warehouse run --rm dbt build

up-orchestration:
	$(COMPOSE) --profile orchestration up -d

up-monitoring:
	$(COMPOSE) --profile monitoring up -d

up-all:
	$(COMPOSE) $(ALL_PROFILES) up -d --build

down:
	$(COMPOSE) $(ALL_PROFILES) down

clean:
	$(COMPOSE) $(ALL_PROFILES) down -v

ps:
	$(COMPOSE) $(ALL_PROFILES) ps

logs:
	$(COMPOSE) $(ALL_PROFILES) logs -f

mongo-status:
	$(COMPOSE) exec mongo1 mongosh -u "$${MONGO_ROOT_USER:-admin}" -p "$${MONGO_ROOT_PASSWORD:-change_me_root_password}" --authenticationDatabase admin --eval "rs.status().members.map(m => ({name: m.name, stateStr: m.stateStr, health: m.health}))"

mongo-indexes:
	$(COMPOSE) exec -T mongo1 mongosh -u "$${MONGO_ROOT_USER:-admin}" -p "$${MONGO_ROOT_PASSWORD:-change_me_root_password}" --authenticationDatabase admin < infra/mongo/init-indexes.js

seed:
	python -m services.generator --mode mongo --seed-only --classes 12 --parts 250 --drivers 100

generate:
	python -m services.generator --mode $(or $(MODE),mongo) --count $(or $(COUNT),10000) --rate $(or $(RATE),0)

dbt-build:
	$(COMPOSE) --profile warehouse run --rm dbt build

backup:
	$(COMPOSE) exec -T mongo1 bash -s < infra/scripts/backup_mongo.sh

benchmark:
	python infra/scripts/benchmark_mongo_indexes.py

test:
	pytest -m "not integration" -v

test-integration:
	pytest -m integration -v

lint:
	ruff check services pipelines quality airflow tests
