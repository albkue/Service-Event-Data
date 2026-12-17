# Service-Event Data Platform

An end-to-end **Data Engineering & MongoDB DBA** platform built for a **roadside-assistance and car-parts** domain. It demonstrates operational API ingestion, MongoDB replica set administration, real-time Change Data Capture (CDC), streaming-to-lakehouse ingestion with dead-letter routing, Medallion batch processing, dimensional star-schema modeling with dbt, automated data quality gates, Airflow orchestration, and Prometheus/Grafana observability — all reproducible locally via profile-staged Docker Compose.

---

## 1. Project Overview & Goals

### What This Platform Solves
Roadside-assistance operations generate high-frequency transactional mutations (dispatch tickets, driver status/location updates, parts inventory changes) alongside high-volume search telemetry (customers and technicians looking up compatible replacement parts). This platform decouples operational serving from analytics so both run reliably without contention:

- **G1 — Full-Core Data Engineering**: End-to-end lifecycle covering `ingest -> stream -> batch -> model -> quality -> orchestrate -> serve -> operate`.
- **G2 — MongoDB Administration (DBA)**: 3-node authenticated replica set (`rs0`), query-aligned compound & `2dsphere` index tuning with pre/post benchmarks, scheduled `mongodump --oplog` backups with verified clean restores, and a documented primary step-down failover drill.
- **G3 — Portfolio-Ready Engineering Standards**: Reproducible one-command staged startup (`Makefile`), idempotent replays & backfills, automated unit/schema tests, GitHub Actions CI, ADRs, and an ops runbook.

### Scope & Non-Goals (v1)
- **In Scope**: Synthetic data only (1M+ realistic events), local Docker Compose with staged RAM profiles (8–16 GB RAM dev machines), full CI & test suite.
- **Non-Goals (v1)**: Multi-cloud deployment, Kubernetes, Terraform, real customer PII, or ML models (planned for v2: car-part image-search metadata).

---

## 2. System Architecture

```mermaid
flowchart TB
    subgraph Ingest["1. Operational Layer (Profile: core)"]
        GEN["Synthetic Event Generator<br/>(Python asyncio, 1M+ events,<br/>API & Mongo bulk modes)"]
        API["FastAPI Service<br/>(Pydantic v2, AsyncMongoClient,<br/>/health /ready /metrics)"]
        M1[("MongoDB Primary<br/>mongo1 (rs0)")]
        M2[("MongoDB Secondary<br/>mongo2 (rs0)")]
        M3[("MongoDB Secondary<br/>mongo3 (rs0)")]
        GEN -->|"HTTP REST / Bulk"| API
        API -->|"CRUD + Atomic $push"| M1
        M1 <-->|"Oplog Replication<br/>(Keyfile Auth)"| M2
        M1 <-->|"Oplog Replication"| M3
    end

    subgraph Stream["2. CDC & Streaming Layer (Profile: streaming)"]
        DEB["Kafka Connect<br/>(Debezium MongoDB Connector)"]
        KAFKA[["Apache Kafka (KRaft)<br/>ops.roadside_ops.*"]]
        DLQ[["Dead-Letter Topics<br/>ops.dlq.*"]]
        SPARK_S["Spark Structured Streaming<br/>(Schema Validation + Bronze Writer)"]
        M1 -->|"Change Streams"| DEB
        DEB -->|"Insert / Update / Delete"| KAFKA
        KAFKA --> SPARK_S
        SPARK_S -.->|"Malformed / Missing Keys"| DLQ
    end

    subgraph Lakehouse["3. Medallion Data Lake (MinIO S3)"]
        BRONZE[("Bronze Parquet<br/>Raw immutable CDC<br/>dt=YYYY-MM-DD")]
        SILVER[("Silver Parquet<br/>Deduped, typed,<br/>tombstones dropped")]
        GOLD[("Gold Parquet<br/>Conformed entities &<br/>daily KPI summary")]
        SPARK_S -->|"Append"| BRONZE
        BRONZE -->|"Spark Batch"| SILVER
        SILVER -->|"Spark Batch"| GOLD
    end

    subgraph Warehouse["4. Quality, Warehouse & BI (Profiles: batch, warehouse)"]
        GE{"Data Quality Gate<br/>(Expectation Suites)<br/>Blocks on Failure"}
        PG[("PostgreSQL 16<br/>raw_gold.stg_* -> analytics.*")]
        DBT["dbt-core + dbt-postgres<br/>(Star Schema + Tests)"]
        GOLD --> GE
        GE -->|"PASS: ON CONFLICT Upsert"| PG
        PG --> DBT
    end

    subgraph Ops["5. Orchestration & Observability (Profiles: orchestration, monitoring)"]
        AF["Apache Airflow<br/>(Daily Batch + Backfill + Backup DAGs)"]
        PROM["Prometheus + Alert Rules<br/>+ MongoDB Exporter"]
        GRAF["Grafana Dashboards<br/>(Operational + Warehouse KPIs)"]
        AF -.->|"Triggers & Gates"| SILVER
        AF -.->|"Triggers"| GE
        AF -.->|"Triggers"| DBT
        PROM -.->|"Scrapes /metrics & rs0"| API
        PROM -.-> M1
        PROM --> GRAF
        DBT --> GRAF
    end
```

### Tech Stack by Layer

| Layer | Technology | Role in Platform |
|-------|------------|------------------|
| **Operational API** | Python 3.12, FastAPI, Pydantic v2, PyMongo (`AsyncMongoClient`) | Async CRUD endpoints, validation, atomic status history updates, Prometheus `/metrics` |
| **Synthetic Load** | Custom asyncio generator (`services/generator`) | Deterministic (`--seed`) 1M+ event generation with configurable `--rate` |
| **Operational DB** | MongoDB 7.0.14 (3-node Replica Set `rs0`) | Document store with keyfile auth, oplog for CDC, compound & `2dsphere` indexes |
| **CDC & Messaging** | Debezium 2.7 (Kafka Connect) + Apache Kafka 3.8 (KRaft) | Captures all inserts/updates/deletes without Zookeeper overhead; routes bad records to DLQ |
| **Lakehouse Storage** | MinIO (S3-compatible) + Apache Parquet | Medallion storage (`bronze/`, `silver/`, `gold/`, `checkpoints/`) |
| **Stream & Batch** | Apache Spark 3.5.3 (PySpark) | Streaming Bronze ingestion + idempotent date-partitioned Bronze -> Silver -> Gold batch ETL |
| **Quality Gate** | Declarative Expectation Suites (`quality/`) + dbt tests | Validates nulls, uniqueness, enums, and numeric ranges; non-zero exit blocks downstream tasks |
| **Data Warehouse** | PostgreSQL 16 + dbt-core / dbt-postgres 1.8 | Idempotent staging upserts (`raw_gold`) transformed into Star Schema (`analytics`) |
| **Orchestration & CI** | Apache Airflow 2.10 (LocalExecutor) + GitHub Actions | Scheduled daily batch & backup DAGs with retries/backfills; automated lint + pytest CI |
| **Monitoring & DBA** | Prometheus, Percona MongoDB Exporter, Grafana 11, `mongodump` | Real-time API/Mongo metrics, warehouse dashboards, alert rules, backup/restore & failover drill |

---

## 3. End-to-End Data Flow

### Real-Time Ingestion & Streaming Path (Seconds)
1. **Event Generation / API Write**: The generator (`services/generator`) or client calls FastAPI (`POST/PATCH/DELETE` on `/api/v1/requests`, `/drivers`, `/parts`, `/classes`, `/search-events`). Pydantic v2 validates payloads (e.g., WGS84 coordinate bounds, enum values, positive prices) and FastAPI writes to the `roadside_ops` MongoDB replica set while incrementing Prometheus counters.
2. **CDC Capture**: Debezium (`mongodb-roadside-ops` connector) tails the MongoDB replica set Change Streams (`capture.mode=change_streams_update_full`) and publishes every create (`c`), snapshot read (`r`), update (`u`), and delete (`d`) event to `ops.roadside_ops.<collection>`.
3. **Stream Validation & Bronze Landing**: Spark Structured Streaming (`pipelines/streaming/bronze_ingest.py`) subscribes to `ops.roadside_ops.*` in micro-batches:
   - **Valid records** are written as immutable Parquet rows partitioned by event date (`s3a://lakehouse/bronze/<collection>/dt=YYYY-MM-DD/`), preserving Kafka offset/partition metadata for deterministic deduplication.
   - **Invalid records** (malformed JSON, unknown operation, or missing required business fields) are never silently dropped — they are routed to `ops.dlq.<collection>` with the exact `error_reason` and raw payload (`FR-11`).
   - Null delete tombstones emitted by Debezium for Kafka log compaction are cleanly ignored.

### Daily Batch, Quality Gate & Warehouse Path (Scheduled / Backfillable)
```mermaid
sequenceDiagram
    participant AF as Airflow (Daily / Backfill {{ ds }})
    participant B2S as Spark: Bronze -> Silver
    participant S2G as Spark: Silver -> Gold
    participant QG as Quality Gate (quality/)
    participant PG as Postgres (raw_gold)
    participant DBT as dbt build (analytics)
    participant BI as Grafana Dashboard

    AF->>B2S: Run for --run-date {{ ds }}
    B2S->>B2S: Deduplicate by (business_key) using latest (event_ts, partition, offset)<br/>Drop op == 'd' deletes & unwrap Extended JSON
    B2S->>S2G: Overwrite silver/<entity>/run_date={{ ds }}
    S2G->>S2G: Enrich parts with class names & compute daily_kpi_summary
    S2G->>QG: Overwrite gold/<entity>/run_date={{ ds }}
    QG->>QG: Validate null, unique, accepted_values & range expectations
    alt Any expectation fails
        QG-->>AF: Exit 1 (Alert triggered; downstream blocked)
    else All expectations pass
        QG->>PG: Trigger idempotent INSERT ... ON CONFLICT DO UPDATE
        PG->>DBT: Run dbt models (dim_*, fact_*) + dbt schema tests
        DBT->>BI: Warehouse star schema updated for Grafana queries
    end
```

### Idempotency Guarantee (`NFR-2`)
Every stage can be replayed or backfilled safely without duplicating rows:
- **MongoDB**: Unique business-key indexes (`request_id`, `driver_id`, `part_id`, `sku`, `event_id`, `class_id`) prevent duplicate operational records (`409 Conflict` in API; `ordered=False` ignore-11000 in bulk generator).
- **Spark Silver/Gold**: Deduplicates CDC replays by `(event_ts, kafka_partition, kafka_offset)` and writes with `spark.sql.sources.partitionOverwriteMode=dynamic`.
- **PostgreSQL & dbt**: Uses `INSERT ... ON CONFLICT (<pk>) DO UPDATE` into `raw_gold.stg_*`, followed by clean dbt table rebuilds and schema assertions.

---

## 4. Data Modeling

### Operational Store: MongoDB (`roadside_ops`)
Designed around access patterns using explicit **embed vs. reference** rules:

| Collection | Embedded Fields | Referenced Fields | Key Indexes (`init-indexes.js`) |
|------------|-----------------|-------------------|---------------------------------|
| `service_requests` | `status_history` (bounded transitions), `vehicle`, `location` (GeoJSON) | `driver_id`, `part_ids[]` | `ux_requests_request_id`, `{status: 1, created_at: -1}`, `{driver_id: 1, created_at: -1}`, `{location: "2dsphere"}` |
| `drivers` | `current_location` (GeoJSON), `service_regions[]`, `skills[]` | — | `ux_drivers_driver_id`, `{status: 1, rating: -1}`, `{current_location: "2dsphere"}` |
| `parts` | `attributes` (`oem_code`, `warranty_months`, `weight_kg`) | `class_id` | `ux_parts_part_id`, `ux_parts_sku`, `{class_id: 1, brand: 1}` |
| `search_events` | `filters` | `part_id`, `class_id` (never embeds full part) | `ux_search_events_event_id`, `{part_id: 1, created_at: -1}`, `{created_at: -1}` |
| `classes` | — | `parent_class_id` | `ux_classes_class_id`, `{parent_class_id: 1}` |

### Analytical Warehouse: PostgreSQL Star Schema (`analytics` via dbt)
- **Fact Tables**:
  - `analytics.fact_requests` — Grain: 1 row per `request_id`. Links to `dim_driver`, `dim_part`, `dim_time`, and `dim_location`. Measures: `response_time_sec`, `part_count`, `estimated_cost`, `is_completed`.
  - `analytics.fact_search_events` — Grain: 1 row per `event_id`. Links to `dim_part` and `dim_time`. Measures: `result_count`, `latency_ms`, `has_part_click`.
- **Dimension Tables**:
  - `analytics.dim_driver` (driver attributes + `rating_tier`)
  - `analytics.dim_part` (part specs enriched with `class_name` + `in_stock`)
  - `analytics.dim_time` (UTC calendar attributes + `is_weekend`)
  - `analytics.dim_location` (conformed `city`/`region` surrogate key + average coordinates)
- **dbt Tests**: Every primary key enforces `unique` + `not_null`; every foreign key enforces `relationships`; status/priority columns enforce `accepted_values`.

---

## 5. Quick Start (Staged Profiles for 8–16 GB RAM)

Docker Compose assigns every container to explicit profiles so developers can run the full platform or start layers incrementally without exhausting local RAM:

1. **Create `.env` from the template** (`.env` is gitignored):
   ```bash
   cp .env.example .env
   ```
2. **Start services in stages** (or run `make up` / `make up-all`):
   ```bash
   make up-core           # Phase 1: MongoDB 3-node RS (rs0) + FastAPI (:8000)
   make up-streaming      # Phase 2: Kafka KRaft + Debezium CDC + MinIO (:9001) + Spark Streaming
   make up-batch          # Phase 3: Spark Batch Bronze -> Silver -> Gold -> Quality Gate -> Postgres
   make up-warehouse      # Phase 4: PostgreSQL (:5432) + dbt build (run + test)
   make up-orchestration  # Phase 5: Apache Airflow (:8080)
   make up-monitoring     # Phase 6: Prometheus (:9090) + MongoDB Exporter + Grafana (:3000)
   ```
3. **Generate synthetic traffic**:
   ```bash
   # High-speed bulk load directly into MongoDB (supports 1,000,000+ events)
   python -m services.generator --mode mongo --count 50000 --batch-size 2000

   # Live HTTP streaming through FastAPI at 100 events/sec
   python -m services.generator --mode api --count 1000 --rate 100
   ```
4. **Run tests & lint**:
   ```bash
   make test              # Run unit tests (no Docker required)
   make test-integration  # Verify live API + MongoDB replica set health
   make lint              # Run Ruff linter across all modules
   ```

### Local Service Endpoints

| Service | URL | Purpose |
|---------|-----|---------|
| **FastAPI OpenAPI / Metrics** | `http://localhost:8000/docs` / `/metrics` | Operational CRUD, `/health`, `/ready`, Prometheus metrics |
| **Kafka Connect (Debezium)** | `http://localhost:8083/connectors` | Inspect `mongodb-roadside-ops` CDC connector status |
| **MinIO Console** | `http://localhost:9001` | Browse `lakehouse` bucket (`bronze/`, `silver/`, `gold/`) |
| **Apache Airflow** | `http://localhost:8080` | `daily_lakehouse_warehouse` & `daily_mongo_backup` DAGs |
| **Prometheus** | `http://localhost:9090` | Scraped FastAPI + MongoDB metrics & alert rules |
| **Grafana** | `http://localhost:3000` | Provisioned `Service-Event Data Platform Overview` dashboard |

---

## 6. DBA Operations, Testing & Verification

- **Replica Set Status & Indexes**: `make mongo-status` and `make mongo-indexes`.
- **Backup & Restore (`FR-13`)**: `make backup` runs `mongodump --oplog --gzip` into `./backups/`; [restore_mongo.sh](infra/scripts/restore_mongo.sh) restores and verifies collection counts on a clean MongoDB instance.
- **Failover Drill (`FR-14`)**: Step-by-step `rs.stepDown(60)` / hard-stop recovery drill documented in [docs/runbook.md](docs/runbook.md).
- **Index Benchmarks (`NFR-6`)**: `make benchmark` runs `explain("executionStats")` comparing forced `COLLSCAN` vs. indexed plans; methodology and results table live in [docs/benchmarks.md](docs/benchmarks.md).
- **CI Pipeline (`NFR-4`)**: [.github/workflows/ci.yml](.github/workflows/ci.yml) runs `ruff`, `pytest`, and `docker compose config` validation on every push and pull request.

---

## 7. Repository Layout

```text
.
├── AGENTS.md                         # Workspace agent constitution & architectural invariants
├── .agents/rules/                    # Modular data-modeling & engineering standards
├── .github/workflows/ci.yml          # GitHub Actions CI (lint, unit tests, Compose validation)
├── docker-compose.yml                # Profile-staged local runtime (core..monitoring)
├── Makefile                          # Reproducible lifecycle, batch, dbt & DBA targets
├── pyproject.toml                    # Python dependencies, pytest & ruff configuration
├── services/
│   ├── api/                          # FastAPI CRUD routers, Pydantic v2 models, AsyncMongoClient
│   └── generator/                    # Deterministic 1M+ synthetic event & catalog generator
├── pipelines/
│   ├── Dockerfile                    # Spark 3.5.3 image with Kafka, S3A, and Postgres JDBC JARs
│   ├── streaming/                    # Kafka -> Validation/DLQ -> MinIO Bronze Parquet
│   └── batch/                        # Bronze -> Silver -> Gold -> Idempotent Postgres loader
├── quality/                          # Great Expectations-aligned quality suites & CLI gate
├── warehouse/dbt/                    # dbt-postgres Star Schema models & schema tests
├── airflow/dags/                     # Daily lakehouse/warehouse DAG & Mongo backup DAG
├── infra/
│   ├── mongo/                        # Replica set initiation & idempotent index scripts
│   ├── kafka/                        # CDC & DLQ topic creation script
│   ├── kafka-connect/                # Debezium MongoDB connector template & registration
│   ├── postgres/                     # Warehouse staging/analytics & Airflow DB init SQL
│   └── scripts/                      # mongodump backup, restore verification & index benchmark
├── monitoring/
│   ├── prometheus/                   # Scrape targets & alerting rules
│   └── grafana/                      # Auto-provisioned datasources & overview dashboard
├── docs/
│   ├── architecture.md               # Storage design & resource profile documentation
│   ├── adr/                          # Architecture Decision Records
│   ├── runbook.md                    # Failover drill, backup/restore, DLQ & backfill procedures
│   └── benchmarks.md                 # Ingest throughput & before/after index benchmark tables
└── tests/                            # Pytest unit & integration test suite (24 unit tests)
```

---

## 8. Milestone Status

| Phase | Deliverable | Status |
|-------|-------------|--------|
| **1. Foundation** | Repo layout, Compose profiles, MongoDB 3-node RS + auth + indexes, FastAPI CRUD, 1M+ Generator | Done |
| **2. Streaming** | Kafka KRaft, Debezium MongoDB CDC, MinIO Bronze Parquet, Spark Streaming + DLQ routing | Done |
| **3. Batch + Modeling** | Spark Batch Bronze -> Silver -> Gold, idempotent PostgreSQL staging loader | Done |
| **4. Transform + Quality** | dbt Star Schema (`fact_*`, `dim_*`) + schema tests, Quality Gate blocking bad loads | Done |
| **5. Orchestration + CI** | Airflow daily batch & Mongo backup DAGs (retries, backfills), GitHub Actions CI | Done |
| **6. Ops + Polish** | Prometheus/Grafana dashboards & alerts, `mongodump`/restore, failover runbook, benchmarks | Done |
