---
description: Service, pipeline, Docker Compose, testing, and DBA operational standards for the Service-Event Data Platform.
---

# Engineering, Pipeline & Ops Standards

## 1. Docker Compose & Staged Profiles
- Define a single canonical `docker-compose.yml` at the repo root with Compose `profiles`:
  - `core`: MongoDB 3-node replica set (`mongo1`, `mongo2`, `mongo3`), `mongo-init`, FastAPI (`api`).
  - `streaming`: Kafka (KRaft mode — no Zookeeper overhead), Kafka Connect (Debezium/MongoDB connector), MinIO, Spark streaming job.
  - `batch`: Spark master/worker for Bronze -> Silver -> Gold processing.
  - `warehouse`: PostgreSQL warehouse + dbt runner.
  - `orchestration`: Apache Airflow (LocalExecutor + Postgres metadata DB).
  - `monitoring`: Prometheus, Grafana, MongoDB Exporter, Metabase (optional).
- Always attach healthchecks to stateful containers (`mongo1..3`, `kafka`, `minio`, `postgres`) and use `depends_on: { condition: service_healthy }`.
- Pin explicit major/minor Docker image tags (never `:latest`).

## 2. FastAPI & Generator Standards
- Keep API code modular: `config.py`, `db.py`, `models/`, `routers/`, `metrics.py`, `main.py`.
- Use FastAPI lifespan context manager for creating/closing the async PyMongo client.
- Support idempotent creation where callers supply a client-generated business ID (return `409 Conflict` or handle cleanly on duplicate keys).
- The synthetic data generator (`services/generator`) must:
  - Produce realistic roadside assistance requests, status transitions, driver assignments, parts, classes, and search events.
  - Support deterministic `--seed` for reproducible benchmarks.
  - Support configurable `--rate` (events/sec), `--count` (scaling cleanly to 1M+ events via async concurrency or batched bulk writes), and `--mode` (`api` vs `mongo`).

## 3. Streaming, Batch & Dead-Letter Handling
- Kafka topic naming convention: `ops.roadside_ops.<collection>` for CDC topics and `ops.dlq.<collection>` for dead-letter records.
- Every Spark job must read config from environment variables, support date-partitioned backfill arguments (`--run-date YYYY-MM-DD`), and write idempotently (dynamic partition overwrite or Postgres staging-table upsert).

## 4. DBA & Observability Practices
- Store replica set keyfile generation and initialization cleanly in `infra/mongo/`; never commit private keyfiles.
- Backup script (`infra/scripts/backup_mongo.sh`) uses `mongodump --oplog --gzip` and writes timestamped archives; restore script verifies row counts against a clean target instance.
- Document every failover drill and benchmark (before/after index `explain("executionStats")`, ingest throughput events/sec) under `docs/`.

## 5. Git, Testing & CI
- Every pull request / push must pass `ruff` lint/format checks and `pytest` unit tests via GitHub Actions.
- Never hardcode hostnames or passwords in code; always load from environment variables with sensible local defaults for testing.
