<div align="center">

# 🚗 Service-Event Data Platform

**An end-to-end Data Engineering Lakehouse & MongoDB DBA platform — running locally on one laptop.**

[![CI](https://github.com/albkue/Service-Event-Data/actions/workflows/ci.yml/badge.svg)](https://github.com/albkue/Service-Event-Data/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async%20PyMongo-009688?logo=fastapi&logoColor=white)
![MongoDB 7.0](https://img.shields.io/badge/MongoDB-7.0%20Replica%20Set-47A248?logo=mongodb&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Kafka-KRaft%20%2B%20Debezium-231F20?logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Spark-3.5%20Stream%20%2B%20Batch-E25A1C?logo=apachespark&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-Star%20Schema-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)

[Why This Repo](#-why-this-isnt-another-toy-pipeline) · [Follow One Event](#-follow-one-event-from-api-to-dashboard) · [Architecture](#-system-architecture) · [Data Modeling](#-data-modeling-mongodb--star-schema) · [Quick Start](#-quick-start-in-3-minutes) · [DBA & Ops](#-mongodb-dba--reliability-engineering)

</div>

---

> **The Scenario:** A driver's car battery dies on the highway in Seattle. They open a roadside-assistance ticket and search for a replacement Bosch 12V battery. Within seconds, that event is validated, replicated across a 3-node MongoDB cluster, streamed via Debezium CDC into Kafka, landed in a MinIO Bronze Parquet lake (with bad records quarantined in a Dead-Letter Topic), deduplicated into Silver & Gold by Spark, checked by automated quality gates, modeled into a PostgreSQL Star Schema by dbt, and visualized in Grafana.

---

## ✨ Why This Isn't Another Toy Pipeline

Most local data-engineering demos spin up a single unauthenticated database and drop broken rows on the floor. This platform is engineered around **production invariants**:

| Capability | What's Actually Built |
| :--- | :--- |
| **🛡️ Real 3-Node MongoDB Replica Set** | Authenticated `rs0` cluster (`mongo1..3`) with keyfile auth, oplog Change Streams, `2dsphere` + compound indexes, `mongodump --oplog` backups, and a documented primary step-down failover drill. |
| **🚦 Zero Silent Data Loss (DLQ)** | Spark Structured Streaming validates every Debezium CDC envelope. Malformed JSON or missing business keys are **never dropped** — they are routed to `ops.dlq.<collection>` with exact Kafka offsets and error reasons. |
| **🛑 Hard Data Quality Gates** | Expectation suites check nullability, uniqueness, allowed enums, and coordinate/price bounds. If a single check fails, Airflow **blocks** the PostgreSQL load and dbt run automatically. |
| **🔁 100% Idempotent Replays & Backfills** | Replay Kafka topics, re-run Spark batch jobs, or backfill Airflow DAGs (`{{ ds }}`) any number of times without duplicates (deterministic CDC offset dedup + dynamic partition overwrites + Postgres `ON CONFLICT` upserts). |
| **💻 Laptop-Friendly Staged Profiles** | Designed for **8–16 GB RAM** dev machines via 6 explicit Docker Compose profiles (`core`, `streaming`, `batch`, `warehouse`, `orchestration`, `monitoring`) and Kafka KRaft (no Zookeeper overhead). |
| **📈 Built for 1M+ Events** | Dual-mode asyncio generator streams realistic traffic through FastAPI at any `--rate` **or** bulk-loads 1,000,000+ deterministic (`--seed`) documents into MongoDB in constant memory. |

---

## 🔎 Follow One Event: From API to Dashboard

Here is what happens to a single roadside ticket (`req_000421`) as it travels through all 6 layers:

```text
 1. INGEST       POST /api/v1/requests  ──► Pydantic v2 validates GeoJSON & payload
                      │                     FastAPI writes to MongoDB Primary (rs0)
                      ▼
 2. CDC          MongoDB Oplog ───────────► Debezium publishes JSON envelope to
                      │                     Kafka topic: ops.roadside_ops.service_requests
                      ▼
 3. STREAM       Spark Structured ────────► Valid?  ──► s3a://lakehouse/bronze/.../dt=2026-12-17/
                 Streaming                  Broken? ──► Kafka DLQ: ops.dlq.service_requests
                      │
                      ▼
 4. MEDALLION    Spark Batch (Daily) ─────► Deduplicate by (event_ts, partition, offset)
                 Bronze ─► Silver ─► Gold   Drop deletes (op='d') & compute daily_kpi_summary
                      │
                      ▼
 5. QUALITY      Expectation Suites ──────► All checks PASS? ──► Upsert raw_gold.stg_*
                 (quality/run_checks.py)    Any check FAILS? ──► Exit 1 (Pipeline halts!)
                      │
                      ▼
 6. SERVE        dbt build (Postgres) ────► analytics.fact_requests + dim_driver/part/time/location
                                            Grafana queries live Prometheus + Warehouse KPIs
```

<details>
<summary><b>👀 Peek at an actual operational document vs. its Star Schema warehouse row</b></summary>

**MongoDB Document (`roadside_ops.service_requests`)** — embeds bounded `status_history` & GeoJSON `location`, references `driver_id` & `part_ids`:
```json
{
  "request_id": "req_000421",
  "customer_id": "cust_041920",
  "vehicle": { "make": "Toyota", "model": "Camry", "year": 2021 },
  "issue_type": "dead_battery",
  "status": "completed",
  "priority": "high",
  "driver_id": "drv_00018",
  "part_ids": ["prt_000012"],
  "location": { "type": "Point", "coordinates": [-122.3321, 47.6062], "city": "Seattle", "region": "WA" },
  "status_history": [
    { "status": "created", "changed_at": "2026-12-17T08:00:00Z", "note": "Customer opened ticket" },
    { "status": "arrived", "changed_at": "2026-12-17T08:14:20Z", "note": "Technician on scene" },
    { "status": "completed", "changed_at": "2026-12-17T08:31:00Z", "note": "Battery replaced" }
  ],
  "response_time_sec": 860,
  "estimated_cost": 189.50
}
```

**PostgreSQL Star Schema (`analytics.fact_requests`)** — flattened, conformed, and tested by dbt:
```sql
SELECT t.full_date, l.city, d.driver_name, f.issue_type, f.response_time_sec, f.estimated_cost
FROM analytics.fact_requests f
JOIN analytics.dim_time t     ON f.date_key = t.date_key
JOIN analytics.dim_location l ON f.location_key = l.location_key
JOIN analytics.dim_driver d   ON f.driver_id = d.driver_id
WHERE f.is_completed = TRUE;
```

</details>

---

## 🏗️ System Architecture

```mermaid
flowchart TB
    subgraph Core["1. Operational Layer · profile: core"]
        GEN["Synthetic Generator<br/>1M+ events · API & Bulk"]
        API["FastAPI + Async PyMongo<br/>/api/v1/* · /ready · /metrics"]
        M1[("MongoDB Primary<br/>mongo1 · rs0")]
        M2[("Secondary<br/>mongo2")]
        M3[("Secondary<br/>mongo3")]
        GEN --> API --> M1
        M1 <--> M2
        M1 <--> M3
    end

    subgraph Streaming["2. Real-Time CDC & Lakehouse · profile: streaming"]
        DEB["Debezium<br/>Kafka Connect"]
        KAFKA[["Kafka (KRaft)<br/>ops.roadside_ops.*"]]
        DLQ[["Dead-Letter Topics<br/>ops.dlq.*"]]
        SPARK_S["Spark Streaming<br/>Contract Validation"]
        M1 -->|"Change Streams"| DEB --> KAFKA --> SPARK_S
        SPARK_S -.->|"Invalid JSON / Schema"| DLQ
    end

    subgraph Lake["3. MinIO Medallion Lakehouse (Parquet)"]
        B[("Bronze<br/>Raw CDC")]
        S[("Silver<br/>Deduped & Typed")]
        G[("Gold<br/>Conformed & KPIs")]
        SPARK_S --> B -->|"Spark Batch"| S -->|"Spark Batch"| G
    end

    subgraph Warehouse["4. Quality & Analytics · profiles: batch, warehouse"]
        QG{"Quality Gate<br/>Blocks on Failure"}
        PG[("PostgreSQL 16<br/>raw_gold → analytics")]
        DBT["dbt-postgres<br/>Star Schema + Tests"]
        G --> QG -->|"ON CONFLICT Upsert"| PG --> DBT
    end

    subgraph Ops["5. Orchestration & Observability · profiles: orchestration, monitoring"]
        AF["Apache Airflow<br/>Daily Batch · Backfill · Backup"]
        PROM["Prometheus + Alerts<br/>+ MongoDB Exporter"]
        GRAF["Grafana<br/>Ops & KPI Dashboards"]
        AF -.-> S
        AF -.-> QG
        AF -.-> DBT
        PROM -.-> API
        PROM -.-> M1
        PROM --> GRAF
        DBT --> GRAF
    end
```

### Batch & Quality Gate Control Flow

```mermaid
sequenceDiagram
    participant AF as Airflow ({{ ds }})
    participant B2S as Spark: Bronze → Silver
    participant S2G as Spark: Silver → Gold
    participant QG as Quality Gate
    participant PG as Postgres Warehouse
    participant DBT as dbt run & test

    AF->>B2S: Run for --run-date {{ ds }}
    B2S->>S2G: Dynamic partition overwrite (silver/run_date={{ ds }})
    S2G->>QG: Dynamic partition overwrite (gold/run_date={{ ds }})
    QG->>QG: Validate null, unique, enum & range suites
    alt Quality Check Fails
        QG-->>AF: Exit 1 → Alert fired & downstream blocked
    else All Checks Pass
        QG->>PG: Idempotent INSERT ... ON CONFLICT DO UPDATE
        PG->>DBT: Build fact_* & dim_* tables + run schema tests
    end
```

---

## 🗄️ Data Modeling: MongoDB & Star Schema

```mermaid
erDiagram
    dim_driver ||--o{ fact_requests : "dispatched_to"
    dim_part ||--o{ fact_requests : "primary_part"
    dim_time ||--o{ fact_requests : "created_on"
    dim_location ||--o{ fact_requests : "occurred_at"
    dim_part ||--o{ fact_search_events : "clicked_part"
    dim_time ||--o{ fact_search_events : "searched_on"

    fact_requests {
        varchar request_id PK
        varchar driver_id FK
        varchar part_id FK
        int date_key FK
        varchar location_key FK
        int response_time_sec
        numeric estimated_cost
        bool is_completed
    }
    fact_search_events {
        varchar event_id PK
        varchar part_id FK
        int date_key FK
        int result_count
        float latency_ms
        bool has_part_click
    }
    dim_driver {
        varchar driver_id PK
        varchar driver_status
        float rating
        varchar rating_tier
    }
    dim_part {
        varchar part_id PK
        varchar sku
        varchar brand
        varchar class_name
        numeric unit_price
    }
    dim_time {
        int date_key PK
        date full_date
        bool is_weekend
    }
    dim_location {
        varchar location_key PK
        varchar city
        varchar region
    }
```

<details>
<summary><b>📋 MongoDB Embed vs. Reference Strategy & Indexes (5 Collections)</b></summary>

| Collection | Embedded (Always Read Together) | Referenced (Independent / Unbounded) | Defined Indexes ([init-indexes.js](infra/mongo/init-indexes.js)) |
| :--- | :--- | :--- | :--- |
| **`service_requests`** | `status_history`, `vehicle`, `location` (GeoJSON) | `driver_id`, `part_ids[]` | `ux_requests_request_id`, `{status: 1, created_at: -1}`, `{driver_id: 1, created_at: -1}`, `{location: "2dsphere"}` |
| **`drivers`** | `current_location`, `service_regions[]`, `skills[]` | — | `ux_drivers_driver_id`, `{status: 1, rating: -1}`, `{current_location: "2dsphere"}` |
| **`parts`** | `attributes` (`oem_code`, `warranty_months`, `weight_kg`) | `class_id` | `ux_parts_part_id`, `ux_parts_sku`, `{class_id: 1, brand: 1}` |
| **`search_events`** | `filters` | `part_id`, `class_id` | `ux_search_events_event_id`, `{part_id: 1, created_at: -1}`, `{created_at: -1}` |
| **`classes`** | — | `parent_class_id` | `ux_classes_class_id`, `{parent_class_id: 1}` |

</details>

---

## ⚡ Quick Start in 3 Minutes

### 1. Clone & Configure
```bash
git clone https://github.com/albkue/Service-Event-Data.git
cd Service-Event-Data
cp .env.example .env
```

### 2. Boot in Stages (or Everything at Once)
```bash
make up-core           # Phase 1: MongoDB 3-node RS (rs0) + FastAPI (:8000)
make up-streaming      # Phase 2: Kafka KRaft + Debezium CDC + MinIO (:9001) + Spark Streaming
make generate          # Seed catalog & pump 10,000 realistic events
make up-batch          # Phase 3: Spark Bronze -> Silver -> Gold -> Quality Gate -> Postgres
make up-warehouse      # Phase 4: dbt build (models + unique/not_null/FK tests)
make up-orchestration  # Phase 5: Apache Airflow (:8080)
make up-monitoring     # Phase 6: Prometheus (:9090) + MongoDB Exporter + Grafana (:3000)
```
> 💡 Running on 16 GB+ RAM? Use `make up-all` to launch all 6 profiles together, and `make down` / `make clean` to stop or reset volumes.

### 3. Generate Traffic & Run Tests
```bash
# Stream live through FastAPI at 100 events/sec
python -m services.generator --mode api --count 1000 --rate 100

# Or bulk-load 1,000,000 realistic events directly into MongoDB for benchmarks
python -m services.generator --mode mongo --count 1000000 --batch-size 5000

# Verify locally (24 unit tests, zero Docker required)
make test
make lint
```

### 🖥️ Live UI & Service Endpoints

| Service | URL | What to Inspect |
| :--- | :--- | :--- |
| **FastAPI Interactive Docs** | `http://localhost:8000/docs` | Try CRUD endpoints, `/ready` (rs0 check), and `/metrics` |
| **Kafka Connect (Debezium)** | `http://localhost:8083/connectors` | Verify `mongodb-roadside-ops` connector state |
| **MinIO Object Storage** | `http://localhost:9001` | Browse `lakehouse/` (`bronze/`, `silver/`, `gold/` Parquet) |
| **Apache Airflow** | `http://localhost:8080` | Trigger/backfill `daily_lakehouse_warehouse` & `daily_mongo_backup` |
| **Prometheus** | `http://localhost:9090` | Live FastAPI latency, MongoDB RS health, and alert rules |
| **Grafana Dashboard** | `http://localhost:3000` | Pre-provisioned **Service-Event Data Platform Overview** |

---

## 🛠️ MongoDB DBA & Reliability Engineering

This repository doubles as a hands-on MongoDB DBA lab:

- **🔄 Primary Failover Drill ([docs/runbook.md](docs/runbook.md))**: Step down `mongo1` with `rs.stepDown(60)` while live FastAPI traffic is flowing, observe automatic election (`5–12s`), verify zero-restart API recovery via `/ready`, and confirm Debezium resumes Change Stream capture seamlessly.
- **💾 Point-in-Time Backup & Clean Restore**: Run `make backup` (`mongodump --oplog --gzip`) and verify restoration onto a fresh MongoDB container with [infra/scripts/restore_mongo.sh](infra/scripts/restore_mongo.sh).
- **⚡ Query Tuning Benchmarks ([docs/benchmarks.md](docs/benchmarks.md))**: Run `make benchmark` to compare forced `COLLSCAN` (`$natural` hint) vs. indexed `IXSCAN` plans using `explain("executionStats")` across all hot operational queries.
- **🚨 Alerting Rules ([alerts.yml](monitoring/prometheus/alerts.yml))**: Pre-configured Prometheus alerts for FastAPI 5xx spikes (`>5%`), p95 latency (`>500ms`), unhealthy MongoDB replica set members, and Kafka consumer lag.

---

<details>
<summary><b>🗂️ Tech Stack & Full Repository Map</b></summary>

```text
.
├── .github/workflows/ci.yml          # GitHub Actions CI: Ruff lint, Pytest, Compose config check
├── docker-compose.yml                # 6 staged resource profiles (core → monitoring)
├── Makefile                          # One-command startup, generation, dbt, backup & benchmarks
├── services/
│   ├── api/                          # FastAPI app, Pydantic v2 schemas, AsyncMongoClient, Prometheus
│   └── generator/                    # Deterministic 1M+ event & catalog generator (API + Mongo modes)
├── pipelines/
│   ├── Dockerfile                    # Apache Spark 3.5.3 with Kafka, S3A, and Postgres JDBC JARs
│   ├── streaming/                    # Kafka CDC validation, Bronze Parquet writer & DLQ routing
│   └── batch/                        # Bronze → Silver dedup, Gold KPIs, idempotent Postgres upserts
├── quality/                          # Great Expectations-aligned suites & blocking CLI gate
├── warehouse/dbt/                    # dbt-postgres Star Schema (fact_*, dim_*) & schema tests
├── airflow/dags/                     # Backfillable daily lakehouse DAG & scheduled Mongo backup DAG
├── infra/
│   ├── mongo/                        # Replica set initiation & idempotent index definitions
│   ├── kafka/ & kafka-connect/       # CDC/DLQ topics & Debezium MongoDB connector registration
│   ├── postgres/                     # Warehouse staging/analytics & Airflow DB init DDL
│   └── scripts/                      # mongodump backup, clean restore & index explain benchmarks
├── monitoring/
│   ├── prometheus/                   # Scrape configs & alerting rules
│   └── grafana/                      # Auto-provisioned Prometheus/Postgres datasources & dashboard
├── docs/
│   ├── architecture.md               # Storage decisions & resource profile design
│   ├── adr/0001-phase1-foundation.md # Architecture Decision Record
│   ├── runbook.md                    # Failover drill, backup/restore, DLQ & backfill procedures
│   └── benchmarks.md                 # Ingest throughput & pre/post-index benchmark tables
└── tests/                            # 24 unit tests + live-stack integration test
```

</details>

---

## 📚 Deep-Dive Documentation

- 🏛️ **[Architecture Guide](docs/architecture.md)** — Storage patterns, Medallion design, and RAM profile strategy
- 📝 **[ADR-0001: Foundation Decisions](docs/adr/0001-phase1-foundation.md)** — Why MongoDB RS from Phase 1, native `AsyncMongoClient`, and dual-mode generation
- 🚨 **[Operations Runbook](docs/runbook.md)** — Step-by-step failover drill, backup/restore verification, DLQ triage, and Airflow backfills
- 📊 **[Benchmarks](docs/benchmarks.md)** — Reproducible ingest throughput and pre/post-index query latency methodology
