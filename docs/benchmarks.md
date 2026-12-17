# Benchmarks — Service-Event Data Platform (NFR-6)

## How to Reproduce Benchmarks

1. Start the core stack and load 100,000+ synthetic events (or 1,000,000 for full scale):
   ```bash
   make up-core
   python -m services.generator --mode mongo --count 100000 --batch-size 2000
   ```
2. Run the automated pre/post-index `explain("executionStats")` benchmark:
   ```bash
   make benchmark
   ```
   *(Compares forced `COLLSCAN` via `$natural` hint against the defined compound indexes in `infra/mongo/init-indexes.js`.)*

## Ingest Throughput Benchmarks

| Mode | Dataset Size | Batch / Concurrency | Throughput (events/sec) | Notes |
|------|-------------:|---------------------|------------------------:|-------|
| `mongo` bulk (`ordered=False`) | 100,000 | `batch_size=2000` | _Run `make generate COUNT=100000` to record_ | Local 3-node RS (`rs0`), 0.25 GB WT cache/node |
| `mongo` bulk (`ordered=False`) | 1,000,000 | `batch_size=5000` | _Run `make generate COUNT=1000000` to record_ | Full FR-2 scale target |
| `api` HTTP (`httpx` async) | 5,000 | `concurrency=20` | _Run `make generate MODE=api COUNT=5000` to record_ | Includes Pydantic v2 validation + Prometheus metrics |

## Query Latency: Before vs. After Indexes

| Query | Mode | Plan Stage | Docs Examined | Keys Examined | Exec Time (ms) |
|-------|------|------------|--------------:|--------------:|---------------:|
| `requests_by_status_recent` | Before (`COLLSCAN`) | `COLLSCAN` + `SORT` | _record via `make benchmark`_ | 0 | _TBD_ |
| `requests_by_status_recent` | After (`ix_requests_status_created`) | `IXSCAN` -> `FETCH` | <= 50 | <= 50 | _TBD_ |
| `requests_by_driver_recent` | Before (`COLLSCAN`) | `COLLSCAN` + `SORT` | _record via `make benchmark`_ | 0 | _TBD_ |
| `requests_by_driver_recent` | After (`ix_requests_driver_created`) | `IXSCAN` -> `FETCH` | <= 50 | <= 50 | _TBD_ |
| `search_events_by_part_recent` | Before (`COLLSCAN`) | `COLLSCAN` + `SORT` | _record via `make benchmark`_ | 0 | _TBD_ |
| `search_events_by_part_recent` | After (`ix_search_events_part_created`) | `IXSCAN` -> `FETCH` | <= 50 | <= 50 | _TBD_ |
| `parts_by_class_and_brand` | Before (`COLLSCAN`) | `COLLSCAN` | _record via `make benchmark`_ | 0 | _TBD_ |
| `parts_by_class_and_brand` | After (`ix_parts_class_brand`) | `IXSCAN` -> `FETCH` | <= 50 | <= 50 | _TBD_ |
