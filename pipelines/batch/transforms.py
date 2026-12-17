from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any


def unwrap_mongo_value(value: Any) -> Any:
    """Normalize MongoDB Extended JSON wrappers ($date, $oid, $numberLong, $numberDouble)."""
    if isinstance(value, dict):
        if "$date" in value:
            raw_date = value["$date"]
            if isinstance(raw_date, dict) and "$numberLong" in raw_date:
                ms = int(raw_date["$numberLong"])
                return datetime.fromtimestamp(ms / 1000.0, tz=UTC).isoformat()
            if isinstance(raw_date, (int, float)):
                return datetime.fromtimestamp(raw_date / 1000.0, tz=UTC).isoformat()
            return str(raw_date)
        if "$oid" in value:
            return str(value["$oid"])
        if "$numberLong" in value:
            return int(value["$numberLong"])
        if "$numberInt" in value:
            return int(value["$numberInt"])
        if "$numberDouble" in value:
            return float(value["$numberDouble"])
        return {k: unwrap_mongo_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [unwrap_mongo_value(v) for v in value]
    return value


def deduplicate_bronze_events(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep the latest CDC event per business_key and drop tombstones/deletes (op == 'd').

    Ordering key: (event_ts, kafka_partition, kafka_offset) so replays are deterministic (NFR-2).
    """
    latest_by_key: dict[str, dict[str, Any]] = {}
    for rec in records:
        bkey = rec["business_key"]
        order_key = (
            str(rec.get("event_ts", "")),
            int(rec.get("kafka_partition", -1)),
            int(rec.get("kafka_offset", -1)),
        )
        prev = latest_by_key.get(bkey)
        if prev is None:
            latest_by_key[bkey] = rec
            continue
        prev_key = (
            str(prev.get("event_ts", "")),
            int(prev.get("kafka_partition", -1)),
            int(prev.get("kafka_offset", -1)),
        )
        if order_key >= prev_key:
            latest_by_key[bkey] = rec

    return [rec for rec in latest_by_key.values() if rec.get("op") != "d" and rec.get("after_json")]


def normalize_service_request(after_json: str, run_date: str) -> dict[str, Any]:
    doc = unwrap_mongo_value(json.loads(after_json))
    vehicle = doc.get("vehicle") or {}
    location = doc.get("location") or {}
    coords = location.get("coordinates") or [None, None]
    part_ids = doc.get("part_ids") or []
    return {
        "request_id": str(doc["request_id"]),
        "customer_id": str(doc["customer_id"]),
        "vehicle_make": vehicle.get("make"),
        "vehicle_model": vehicle.get("model"),
        "vehicle_year": int(vehicle["year"]) if vehicle.get("year") is not None else None,
        "issue_type": str(doc["issue_type"]),
        "status": str(doc["status"]),
        "priority": str(doc.get("priority", "normal")),
        "driver_id": doc.get("driver_id"),
        "part_count": len(part_ids),
        "primary_part_id": str(part_ids[0]) if part_ids else None,
        "city": location.get("city"),
        "region": location.get("region"),
        "longitude": float(coords[0]) if len(coords) >= 2 and coords[0] is not None else None,
        "latitude": float(coords[1]) if len(coords) >= 2 and coords[1] is not None else None,
        "response_time_sec": (
            int(doc["response_time_sec"]) if doc.get("response_time_sec") is not None else None
        ),
        "estimated_cost": (
            float(doc["estimated_cost"]) if doc.get("estimated_cost") is not None else None
        ),
        "created_at": str(doc["created_at"]),
        "updated_at": str(doc.get("updated_at", doc["created_at"])),
        "run_date": run_date,
    }


def normalize_driver(after_json: str, run_date: str) -> dict[str, Any]:
    doc = unwrap_mongo_value(json.loads(after_json))
    location = doc.get("current_location") or {}
    coords = location.get("coordinates") or [None, None]
    return {
        "driver_id": str(doc["driver_id"]),
        "name": str(doc["name"]),
        "phone": doc.get("phone"),
        "status": str(doc["status"]),
        "rating": float(doc["rating"]) if doc.get("rating") is not None else None,
        "vehicle_type": doc.get("vehicle_type"),
        "city": location.get("city"),
        "region": location.get("region"),
        "longitude": float(coords[0]) if len(coords) >= 2 and coords[0] is not None else None,
        "latitude": float(coords[1]) if len(coords) >= 2 and coords[1] is not None else None,
        "created_at": str(doc["created_at"]),
        "updated_at": str(doc.get("updated_at", doc["created_at"])),
        "run_date": run_date,
    }


def normalize_part(
    after_json: str,
    run_date: str,
    class_lookup: dict[str, str] | None = None,
) -> dict[str, Any]:
    doc = unwrap_mongo_value(json.loads(after_json))
    attrs = doc.get("attributes") or {}
    class_id = str(doc["class_id"])
    return {
        "part_id": str(doc["part_id"]),
        "sku": str(doc["sku"]),
        "name": str(doc["name"]),
        "brand": str(doc["brand"]),
        "class_id": class_id,
        "class_name": (class_lookup or {}).get(class_id),
        "unit_price": float(doc["unit_price"]),
        "stock_qty": int(doc.get("stock_qty", 0)),
        "warranty_months": (
            int(attrs["warranty_months"]) if attrs.get("warranty_months") is not None else None
        ),
        "created_at": str(doc["created_at"]),
        "updated_at": str(doc.get("updated_at", doc["created_at"])),
        "run_date": run_date,
    }


def normalize_part_class(after_json: str, run_date: str) -> dict[str, Any]:
    doc = unwrap_mongo_value(json.loads(after_json))
    return {
        "class_id": str(doc["class_id"]),
        "name": str(doc["name"]),
        "parent_class_id": doc.get("parent_class_id"),
        "description": doc.get("description"),
        "created_at": str(doc["created_at"]),
        "updated_at": str(doc.get("updated_at", doc["created_at"])),
        "run_date": run_date,
    }


def normalize_search_event(after_json: str, run_date: str) -> dict[str, Any]:
    doc = unwrap_mongo_value(json.loads(after_json))
    filters = doc.get("filters") or {}
    return {
        "event_id": str(doc["event_id"]),
        "session_id": str(doc["session_id"]),
        "query_text": str(doc["query_text"]),
        "brand_filter": filters.get("brand"),
        "part_id": doc.get("part_id"),
        "class_id": doc.get("class_id"),
        "result_count": int(doc.get("result_count", 0)),
        "latency_ms": float(doc.get("latency_ms", 0.0)),
        "created_at": str(doc["created_at"]),
        "run_date": run_date,
    }


def compute_daily_kpi_summary(
    run_date: str,
    requests: list[dict[str, Any]],
    search_events: list[dict[str, Any]],
) -> dict[str, Any]:
    total_requests = len(requests)
    completed_requests = sum(1 for r in requests if r.get("status") == "completed")
    response_times = [
        float(r["response_time_sec"]) for r in requests if r.get("response_time_sec") is not None
    ]
    avg_response_time = (
        round(sum(response_times) / len(response_times), 2) if response_times else None
    )

    total_searches = len(search_events)
    clicked_searches = sum(1 for s in search_events if s.get("part_id"))
    part_click_rate = round(clicked_searches / total_searches, 4) if total_searches > 0 else 0.0

    return {
        "kpi_date": run_date,
        "total_requests": total_requests,
        "completed_requests": completed_requests,
        "avg_response_time_sec": avg_response_time,
        "total_searches": total_searches,
        "part_click_rate": part_click_rate,
        "updated_at": datetime.now(UTC).isoformat(),
    }
