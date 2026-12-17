# Architecture Documentation

## 1. Domain & Storage Design

### Operational Store: MongoDB 3-Node Replica Set (`rs0`)
Why a replica set from Phase 1?
- MongoDB Change Streams (and Debezium / MongoDB Kafka Connector) require a replica set oplog.
- Enables realistic DBA drills: primary stepDown failover, read preference tuning, and point-in-time `mongodump --oplog` backups.

### Collection Design (`roadside_ops`)
| Collection | Pattern | Rationale |
|------------|---------|-----------|
| `service_requests` | Embed `status_history`, `vehicle`, `location`; reference `driver_id`, `part_ids` | Status transitions (3–6 entries) and location are always read with the request; driver and parts live independently. |
| `drivers` | Embed `current_location`, `skills`, `service_regions` | Bounded attributes read on every dispatch lookup. |
| `parts` | Embed `attributes`; reference `class_id` | Part specs are small & always read together; taxonomy (`classes`) is shared. |
| `search_events` | Reference `part_id`, `class_id` | High-volume append-only telemetry; embedding part payloads would cause severe write amplification. |
| `classes` | Self-reference `parent_class_id` | Small taxonomy lookup table for car parts. |

### Analytical Warehouse: PostgreSQL Star Schema (Phase 3–4)
- **Fact Tables**:
  - `fact_requests` (grain: 1 row per service request; measures: `response_time_sec`, `parts_count`, `estimated_cost`)
  - `fact_search_events` (grain: 1 row per search event; measures: `result_count`, `latency_ms`, `has_part_click`)
- **Dimension Tables**:
  - `dim_driver`, `dim_part`, `dim_time`, `dim_location`

## 2. Resource Profile Strategy (8–16 GB Dev Machines)
Docker Compose uses explicit profiles so developers do not run all heavy JVM services simultaneously on constrained laptops:
- `core`: `mongo1`, `mongo2`, `mongo3`, `mongo-init`, `api`
- `streaming` (Phase 2): `kafka`, `kafka-connect`, `minio`, `spark-streaming`
- `batch` (Phase 3): `spark-master`, `spark-worker`
- `warehouse` (Phase 3–4): `postgres`, `dbt`
- `orchestration` (Phase 5): `airflow-*`
- `monitoring` (Phase 6): `prometheus`, `grafana`, `mongodb-exporter`
