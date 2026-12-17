from __future__ import annotations

from fastapi.testclient import TestClient


def test_health_ready_and_metrics(client: TestClient) -> None:
    assert client.get("/health").status_code == 200
    ready = client.get("/ready")
    assert ready.status_code == 200
    assert ready.json()["status"] == "ready"

    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    assert "sedp_api_http_requests_total" in metrics.text


def test_driver_crud_and_duplicate_conflict(client: TestClient) -> None:
    payload = {
        "driver_id": "drv_test_1",
        "name": "Alex Ramirez",
        "phone": "+1-555-201-9001",
        "vehicle_type": "Flatbed Tow Truck",
        "service_regions": ["CA"],
        "skills": ["towing", "battery_swap"],
        "current_location": {
            "type": "Point",
            "coordinates": [-122.4194, 37.7749],
            "city": "San Francisco",
            "region": "CA",
        },
    }
    created = client.post("/api/v1/drivers", json=payload)
    assert created.status_code == 201
    assert created.json()["driver_id"] == "drv_test_1"

    # Duplicate ID returns 409 Conflict (idempotency guard)
    duplicate = client.post("/api/v1/drivers", json=payload)
    assert duplicate.status_code == 409

    # Get & Patch
    fetched = client.get("/api/v1/drivers/drv_test_1")
    assert fetched.status_code == 200
    updated = client.patch("/api/v1/drivers/drv_test_1", json={"status": "busy", "rating": 4.8})
    assert updated.status_code == 200
    assert updated.json()["status"] == "busy"
    assert updated.json()["rating"] == 4.8

    # List with filter
    listed = client.get("/api/v1/drivers", params={"status": "busy", "region": "CA"})
    assert listed.status_code == 200
    assert listed.json()["total"] == 1

    # Delete
    assert client.delete("/api/v1/drivers/drv_test_1").status_code == 204
    assert client.get("/api/v1/drivers/drv_test_1").status_code == 404


def test_part_classes_and_parts_crud(client: TestClient) -> None:
    cls_resp = client.post(
        "/api/v1/classes",
        json={"class_id": "cls_battery", "name": "Batteries", "description": "12V automotive"},
    )
    assert cls_resp.status_code == 201

    part_payload = {
        "part_id": "prt_001",
        "sku": "BOS-BAT-0001",
        "name": "Bosch AGM 12V",
        "brand": "Bosch",
        "class_id": "cls_battery",
        "unit_price": 189.5,
        "stock_qty": 25,
        "attributes": {"voltage": 12, "warranty_months": 36},
    }
    created = client.post("/api/v1/parts", json=part_payload)
    assert created.status_code == 201
    assert created.json()["attributes"]["voltage"] == 12

    # Duplicate SKU blocked
    dup_sku = {**part_payload, "part_id": "prt_002"}
    assert client.post("/api/v1/parts", json=dup_sku).status_code == 409

    # Update stock
    patched = client.patch("/api/v1/parts/prt_001", json={"stock_qty": 24})
    assert patched.status_code == 200
    assert patched.json()["stock_qty"] == 24

    # Delete
    assert client.delete("/api/v1/parts/prt_001").status_code == 204


def test_service_request_lifecycle_and_status_history(client: TestClient) -> None:
    req_payload = {
        "request_id": "req_001",
        "customer_id": "cust_42",
        "vehicle": {"make": "Toyota", "model": "Camry", "year": 2021},
        "issue_type": "dead_battery",
        "priority": "high",
        "part_ids": ["prt_001"],
        "location": {
            "type": "Point",
            "coordinates": [-122.3321, 47.6062],
            "city": "Seattle",
            "region": "WA",
        },
        "estimated_cost": 145.0,
    }
    created = client.post("/api/v1/requests", json=req_payload)
    assert created.status_code == 201
    body = created.json()
    assert body["status"] == "created"
    assert len(body["status_history"]) == 1

    dispatched = client.post(
        "/api/v1/requests/req_001/status",
        json={"status": "dispatched", "driver_id": "drv_test_1", "note": "Assigned nearest unit"},
    )
    assert dispatched.status_code == 200
    assert dispatched.json()["driver_id"] == "drv_test_1"
    assert len(dispatched.json()["status_history"]) == 2

    arrived = client.post(
        "/api/v1/requests/req_001/status",
        json={"status": "arrived", "note": "Technician on scene"},
    )
    assert arrived.status_code == 200
    assert arrived.json()["response_time_sec"] is not None
    assert arrived.json()["response_time_sec"] >= 0
    assert len(arrived.json()["status_history"]) == 3


def test_search_events_create_and_list(client: TestClient) -> None:
    payload = {
        "event_id": "evt_001",
        "session_id": "sess_99",
        "query_text": "Toyota Camry battery",
        "filters": {"brand": "Bosch"},
        "part_id": "prt_001",
        "class_id": "cls_battery",
        "result_count": 12,
        "latency_ms": 23.4,
    }
    resp = client.post("/api/v1/search-events", json=payload)
    assert resp.status_code == 201
    listed = client.get("/api/v1/search-events", params={"part_id": "prt_001"})
    assert listed.status_code == 200
    assert listed.json()["total"] == 1


def test_invalid_coordinates_rejected(client: TestClient) -> None:
    bad_payload = {
        "customer_id": "cust_1",
        "vehicle": {"make": "Honda", "model": "Civic", "year": 2020},
        "issue_type": "flat_tire",
        "location": {"type": "Point", "coordinates": [250.0, 99.0]},
    }
    resp = client.post("/api/v1/requests", json=bad_payload)
    assert resp.status_code == 422
