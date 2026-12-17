---
description: MongoDB document modeling, indexing, CDC readiness, and PostgreSQL star-schema rules for the Service-Event Data Platform.
---

# Data Modeling & Storage Rules

## 1. MongoDB Operational Collections (`roadside_ops` database)
All operational writes flow through FastAPI into a 3-node MongoDB replica set (`rs0`) so Change Streams / Debezium CDC can capture every insert, update, and delete.

### Collections & Embed vs. Reference Rules
1. **`service_requests`**
   - **Embed**: `status_history` (small bounded list of `{status, changed_at, note}` transitions) and `location` (`{type: "Point", coordinates: [lon, lat], city, region}`).
   - **Reference**: `driver_id` (nullable until assigned), `part_ids` (list of referenced part IDs when parts are requested).
   - **Key Fields**: `request_id` (unique business UUID/string), `customer_id`, `vehicle` (embedded `{make, model, year}`), `issue_type`, `status` (`created | dispatched | arrived | in_progress | completed | cancelled`), `priority`, `driver_id`, `part_ids`, `location`, `status_history`, `response_time_sec`, `created_at`, `updated_at`.
2. **`drivers`**
   - **Embed**: `current_location` (`GeoJSON Point`), `service_regions`, `skills`.
   - **Key Fields**: `driver_id` (unique), `name`, `phone`, `status` (`available | busy | offline`), `rating`, `vehicle_type`, `current_location`, `created_at`, `updated_at`.
3. **`parts`**
   - **Embed**: `attributes` (small, always-read-together key-value specs such as OEM number, dimensions, compatibility tags).
   - **Reference**: `class_id` (references `classes.class_id`).
   - **Key Fields**: `part_id` (unique), `sku` (unique), `name`, `brand`, `class_id`, `unit_price`, `stock_qty`, `attributes`, `created_at`, `updated_at`.
4. **`search_events`** (high-volume append-heavy collection)
   - **Reference**: `part_id` (optional clicked/matched part), `class_id`. Never embed full part documents here.
   - **Key Fields**: `event_id` (unique), `session_id`, `query_text`, `filters`, `part_id`, `class_id`, `result_count`, `latency_ms`, `created_at`.
5. **`classes`** (car-part taxonomy / reference data)
   - **Key Fields**: `class_id` (unique), `name`, `parent_class_id`, `description`, `created_at`, `updated_at`.

### Indexing & CDC Rules
- Every collection must define a unique business key index (`request_id`, `driver_id`, `part_id`, `event_id`, `class_id`) to guarantee idempotent upserts and clean warehouse joins.
- Maintain query-aligned compound indexes (e.g. `{status: 1, created_at: -1}`, `{driver_id: 1, created_at: -1}`, `{"location": "2dsphere"}`, `{class_id: 1, brand: 1}`, `{part_id: 1, created_at: -1}`).
- Keep `created_at` and `updated_at` as timezone-aware UTC datetimes on every document.
- Index definitions live in `infra/mongo/init-indexes.js` and must be idempotent (`createIndex` with explicit names).

## 2. Medallion Lakehouse (MinIO S3-Compatible Parquet)
- **Bucket layout**: `s3a://lakehouse/bronze/<collection>/dt=YYYY-MM-DD/`, `silver/<entity>/dt=YYYY-MM-DD/`, `gold/<mart>/dt=YYYY-MM-DD/`.
- **Bronze**: Immutable raw CDC envelopes (operation type `c/u/d`, event timestamp, Kafka offset/partition, raw JSON payload). Never mutate bronze in place.
- **Silver**: Deduplicated by business key + latest CDC timestamp, schema-typed, null/domain validated, tombstones handled.
- **Gold**: Analytical aggregates and conformed dimensions/facts ready for warehouse loading.

## 3. PostgreSQL Star Schema + dbt (`warehouse/dbt`)
- **Facts**: `fact_requests`, `fact_search_events`
- **Dimensions**: `dim_driver`, `dim_part`, `dim_time`, `dim_location`
- Every dbt model must declare `unique` and `not_null` tests on primary keys, `relationships` tests on foreign keys, and `accepted_values` on status/enum columns.
