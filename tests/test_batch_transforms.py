from __future__ import annotations

import json

from pipelines.batch.load_postgres import build_upsert_sql
from pipelines.batch.transforms import (
    compute_daily_kpi_summary,
    deduplicate_bronze_events,
    normalize_part,
    normalize_search_event,
    normalize_service_request,
    unwrap_mongo_value,
)


def test_unwrap_mongo_extended_json() -> None:
    raw = {
        "_id": {"$oid": "676100000000000000000001"},
        "created_at": {"$date": {"$numberLong": "1797465600000"}},
        "unit_price": {"$numberDouble": "129.95"},
        "stock_qty": {"$numberInt": "14"},
    }
    unwrapped = unwrap_mongo_value(raw)
    assert unwrapped["_id"] == "676100000000000000000001"
    assert unwrapped["created_at"].startswith("2026-12-17T00:00:00")
    assert unwrapped["unit_price"] == 129.95
    assert unwrapped["stock_qty"] == 14


def test_deduplicate_bronze_keeps_latest_and_drops_deletes() -> None:
    events = [
        {
            "business_key": "req_1",
            "op": "c",
            "event_ts": "2026-12-17T01:00:00+00:00",
            "kafka_partition": 0,
            "kafka_offset": 1,
            "after_json": json.dumps({"request_id": "req_1", "status": "created"}),
        },
        {
            "business_key": "req_1",
            "op": "u",
            "event_ts": "2026-12-17T01:05:00+00:00",
            "kafka_partition": 0,
            "kafka_offset": 2,
            "after_json": json.dumps({"request_id": "req_1", "status": "completed"}),
        },
        {
            "business_key": "req_deleted",
            "op": "c",
            "event_ts": "2026-12-17T01:00:00+00:00",
            "kafka_partition": 0,
            "kafka_offset": 3,
            "after_json": json.dumps({"request_id": "req_deleted", "status": "created"}),
        },
        {
            "business_key": "req_deleted",
            "op": "d",
            "event_ts": "2026-12-17T01:02:00+00:00",
            "kafka_partition": 0,
            "kafka_offset": 4,
            "after_json": None,
        },
    ]
    deduped = deduplicate_bronze_events(events)
    assert len(deduped) == 1
    assert deduped[0]["business_key"] == "req_1"
    assert json.loads(deduped[0]["after_json"])["status"] == "completed"


def test_silver_normalization_and_gold_kpi_summary() -> None:
    req_json = json.dumps(
        {
            "request_id": "req_10",
            "customer_id": "cust_5",
            "vehicle": {"make": "Ford", "model": "F-150", "year": 2022},
            "issue_type": "flat_tire",
            "status": "completed",
            "priority": "high",
            "driver_id": "drv_1",
            "part_ids": ["prt_1", "prt_2"],
            "location": {
                "type": "Point",
                "coordinates": [-97.7431, 30.2672],
                "city": "Austin",
                "region": "TX",
            },
            "response_time_sec": 600,
            "estimated_cost": 180.5,
            "created_at": "2026-12-17T02:00:00+00:00",
            "updated_at": "2026-12-17T02:30:00+00:00",
        }
    )
    norm_req = normalize_service_request(req_json, "2026-12-17")
    assert norm_req["part_count"] == 2
    assert norm_req["primary_part_id"] == "prt_1"
    assert norm_req["city"] == "Austin"

    part_json = json.dumps(
        {
            "part_id": "prt_1",
            "sku": "MIC-TIR-001",
            "name": "Michelin Defender",
            "brand": "Michelin",
            "class_id": "cls_tires",
            "unit_price": 210.0,
            "stock_qty": 12,
            "attributes": {"warranty_months": 60},
            "created_at": "2026-12-17T00:00:00+00:00",
        }
    )
    norm_part = normalize_part(part_json, "2026-12-17", {"cls_tires": "Tires & Wheels"})
    assert norm_part["class_name"] == "Tires & Wheels"
    assert norm_part["warranty_months"] == 60

    evt1 = normalize_search_event(
        json.dumps(
            {
                "event_id": "evt_1",
                "session_id": "s1",
                "query_text": "tire",
                "filters": {"brand": "Michelin"},
                "part_id": "prt_1",
                "class_id": "cls_tires",
                "result_count": 5,
                "latency_ms": 18.2,
                "created_at": "2026-12-17T03:00:00+00:00",
            }
        ),
        "2026-12-17",
    )
    evt2 = normalize_search_event(
        json.dumps(
            {
                "event_id": "evt_2",
                "session_id": "s2",
                "query_text": "battery",
                "filters": {},
                "part_id": None,
                "class_id": "cls_battery",
                "result_count": 0,
                "latency_ms": 11.0,
                "created_at": "2026-12-17T03:05:00+00:00",
            }
        ),
        "2026-12-17",
    )

    kpi = compute_daily_kpi_summary("2026-12-17", [norm_req], [evt1, evt2])
    assert kpi["total_requests"] == 1
    assert kpi["completed_requests"] == 1
    assert kpi["avg_response_time_sec"] == 600.0
    assert kpi["total_searches"] == 2
    assert kpi["part_click_rate"] == 0.5


def test_build_upsert_sql_idempotent_on_conflict() -> None:
    sql = build_upsert_sql("raw_gold.stg_drivers", ["driver_id", "name", "status"], "driver_id")
    assert "ON CONFLICT (driver_id) DO UPDATE SET" in sql
    assert "name = EXCLUDED.name" in sql
    assert "driver_id = EXCLUDED.driver_id" not in sql
