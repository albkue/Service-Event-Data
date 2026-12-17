---
description: Core engineering rules, architecture invariants, and workflow standards for the Service-Event Data Platform.
---

# Service-Event Data Platform — Agent Rules

## 1. Project Identity & Mission
This repository implements an end-to-end **Service-Event Data Platform** for a roadside-assistance and car-parts domain.
- **Core Pipeline**: `FastAPI -> MongoDB (3-node Replica Set) -> CDC (Kafka Connect / Debezium) -> Kafka -> Spark (Streaming + Batch) -> MinIO (Bronze / Silver / Gold Parquet) -> PostgreSQL Star Schema -> dbt -> Metabase / Grafana`
- **Orchestration & Quality**: Apache Airflow (daily batch DAGs with retries, backfills, and quality gates), Great Expectations + dbt tests, dead-letter topic for malformed records.
- **Operations & DBA**: 3-node MongoDB replica set with auth & keyfile, index tuning with benchmarks, scheduled `mongodump` / tested restore, documented failover drill, Prometheus + Grafana observability.
- **Non-Goals (v1)**: No multi-cloud, Kubernetes, Terraform, real customer PII, or ML models. Synthetic data only.

## 2. Repository Structure (Strict Layout)
Keep modules within their designated boundaries:
- `services/api/` — FastAPI operational API (Pydantic v2, native async PyMongo).
- `services/generator/` — Synthetic event generator (configurable rate, supports 1M+ realistic events).
- `pipelines/streaming/` — Spark Structured Streaming jobs (Kafka -> MinIO Bronze Parquet + DLQ).
- `pipelines/batch/` — Spark batch ETL jobs (Bronze -> Silver -> Gold -> Postgres staging/load).
- `airflow/dags/` — Airflow DAGs (daily batch, quality gates, backfillable, idempotent).
- `warehouse/dbt/` — dbt-core + dbt-postgres models, sources, and schema tests (`fact_*`, `dim_*`).
- `quality/` — Great Expectations suites, checkpoints, and schema contracts.
- `infra/` — Container init scripts (MongoDB replica set init, indexes, keyfile, Postgres init, Kafka Connect configs, backup/restore scripts).
- `monitoring/` — Prometheus scrape configs, alert rules, and Grafana dashboards/provisioning.
- `docs/` — Architecture diagrams, ADRs (`docs/adr/`), benchmarks (`docs/benchmarks.md`), and ops runbook (`docs/runbook.md`).
- `tests/` — Pytest unit and integration tests.

## 3. Non-Negotiable Invariants
1. **Reproducibility (`NFR-1`)**: The full stack (or staged subsets) must start cleanly via `Makefile` targets (`make up`, `make up-core`, `make up-streaming`, `make up-batch`, `make down`).
2. **Staged Resource Profiles**: Local dev targets 8–16 GB RAM. Always assign Docker Compose services to explicit profiles (`core`, `streaming`, `batch`, `warehouse`, `orchestration`, `monitoring`) and set sensible memory limits where appropriate so developers can run services in stages.
3. **Idempotency (`NFR-2`)**: Replaying Kafka messages, re-running Spark batch jobs, re-running Mongo init scripts, or backfilling Airflow DAGs must never create duplicate records or corrupt state. Prefer upserts, deterministic IDs, and partition overwrites.
4. **Data Quality Gates (`FR-10`, `FR-11`)**: Invalid streaming records go to a dead-letter Kafka topic (never silently dropped). Batch quality failures must block downstream warehouse loads and dashboard refreshes.
5. **Security Hygiene (`NFR-7`)**: Never commit `.env`, credentials, keyfiles, or dumps. Commit only `.env.example` with safe placeholder defaults. MongoDB authentication must remain enabled on the replica set.
6. **Thin Vertical Slice First**: Build end-to-end working slices phase by phase (Phase 1 Foundation -> Phase 2 Streaming -> Phase 3 Batch + Warehouse -> Phase 4 dbt + Quality -> Phase 5 Airflow + CI -> Phase 6 Ops + Benchmarks). Do not over-engineer future phases prematurely.

## 4. Coding & Tooling Standards
- **Python 3.11+**: Use type hints everywhere, `pydantic>=2.0`, `pydantic-settings`, and `pymongo>=4.10` (`AsyncMongoClient`) for async MongoDB access. Avoid deprecated `motor` unless explicitly required.
- **No Unbounded Queries**: Every API list endpoint must support pagination (`limit`, `offset`/cursor) and align with defined MongoDB indexes.
- **Structured Logging & Metrics**: Emit structured JSON/key-value logs and expose `/health`, `/ready`, and `/metrics` on application services.
- **Testing & Verification**: Write `pytest` unit tests for models, repositories/services, and generators that run without needing live Docker containers (using dependency injection or fakes), plus clearly marked `@pytest.mark.integration` tests for live stack verification. Run tests before finishing any implementation task.
- **Documentation as Code**: Whenever adding a service, schema change, or architectural tradeoff, update `README.md`, `docs/architecture.md`, or add an ADR in `docs/adr/`.

## 5. Additional Modular Rules
Refer to `.agents/rules/data-modeling.md` for MongoDB document design & Postgres star schema rules, and `.agents/rules/engineering-standards.md` for pipeline, Docker, and CI conventions.
