# ADR-0001: Phase 1 Foundation Choices

- **Status**: Accepted
- **Date**: 2026-12-17

## Context
We need a reproducible local foundation that supports CDC from day one, handles 1M+ synthetic events cleanly, and runs comfortably on an 8–16 GB RAM dev machine.

## Decisions
1. **MongoDB 7.0 3-Node Replica Set (`rs0`) with Keyfile Auth**:
   - Enables oplog-backed CDC in Phase 2 and authentic failover/backup drills in Phase 6.
   - Configured with modest WiredTiger cache limits (`0.25` GB per node in local dev) so 3 nodes fit easily in memory.
2. **Native Async PyMongo (`pymongo.AsyncMongoClient`)**:
   - PyMongo 4.10+ provides first-class async support, avoiding deprecated `motor` wrappers and keeping dependencies minimal and forward-compatible.
3. **Deterministic Business Keys + Idempotent Upserts**:
   - Every collection has a unique business identifier (`request_id`, `driver_id`, `part_id`, `event_id`, `class_id`) alongside MongoDB's `_id`, ensuring safe replays across Kafka, Spark, and dbt.
4. **Dual-Mode Generator (`api` and `mongo`)**:
   - `api` mode validates full HTTP ingest + Pydantic validation + Prometheus metrics.
   - `mongo` mode uses batched `ordered=False` inserts to seed 1M+ documents quickly for benchmarking and downstream Spark/dbt development.
