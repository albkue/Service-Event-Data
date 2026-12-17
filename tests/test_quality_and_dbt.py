from __future__ import annotations

from pathlib import Path

import yaml

from quality.run_checks import validate_datasets


def test_quality_gate_passes_valid_gold_records() -> None:
    datasets = {
        "service_requests": [
            {
                "request_id": "req_1",
                "customer_id": "cust_1",
                "issue_type": "dead_battery",
                "status": "completed",
                "priority": "high",
                "response_time_sec": 420,
                "estimated_cost": 120.0,
                "longitude": -122.4,
                "latitude": 37.7,
            }
        ],
        "drivers": [{"driver_id": "drv_1", "name": "Alex", "status": "available", "rating": 4.9}],
        "parts": [{"part_id": "prt_1", "sku": "BOS-1", "unit_price": 150.0, "stock_qty": 10}],
        "search_events": [
            {
                "event_id": "evt_1",
                "session_id": "sess_1",
                "query_text": "battery",
                "result_count": 4,
                "latency_ms": 14.5,
            }
        ],
    }
    ok, reports = validate_datasets(datasets)
    assert ok is True
    assert all(r.success for r in reports)


def test_quality_gate_blocks_on_invalid_records() -> None:
    bad_datasets = {
        "service_requests": [
            {
                "request_id": "req_dup",
                "customer_id": "cust_1",
                "issue_type": "flat_tire",
                "status": "unknown_status",
                "priority": "normal",
                "response_time_sec": -10,
                "estimated_cost": 50.0,
                "longitude": -122.4,
                "latitude": 37.7,
            },
            {
                "request_id": "req_dup",
                "customer_id": "",
                "issue_type": "flat_tire",
                "status": "completed",
                "priority": "normal",
                "response_time_sec": 100,
                "estimated_cost": 50.0,
                "longitude": -122.4,
                "latitude": 37.7,
            },
        ],
        "drivers": [],
        "parts": [{"part_id": "prt_1", "sku": "SKU-1", "unit_price": -5.0, "stock_qty": 1}],
        "search_events": [],
    }
    ok, reports = validate_datasets(bad_datasets)
    assert ok is False
    req_report = next(r for r in reports if r.suite_name == "gold_service_requests_suite")
    failed_types = {f.expectation_type for f in req_report.failed_checks}
    assert "expect_column_values_to_be_unique" in failed_types
    assert "expect_column_values_to_be_in_set" in failed_types
    assert "expect_column_values_to_be_between" in failed_types
    assert "expect_column_values_to_not_be_null" in failed_types


def test_dbt_star_schema_files_and_tests_present() -> None:
    dbt_root = Path("warehouse/dbt")
    project_cfg = yaml.safe_load((dbt_root / "dbt_project.yml").read_text(encoding="utf-8"))
    assert project_cfg["name"] == "service_event_dw"

    schema_cfg = yaml.safe_load((dbt_root / "models/marts/schema.yml").read_text(encoding="utf-8"))
    model_names = {m["name"] for m in schema_cfg["models"]}
    expected_star_schema = {
        "dim_driver",
        "dim_part",
        "dim_time",
        "dim_location",
        "fact_requests",
        "fact_search_events",
    }
    assert expected_star_schema.issubset(model_names)

    for model_name in expected_star_schema:
        sql_path = dbt_root / "models/marts" / f"{model_name}.sql"
        assert sql_path.exists(), f"Missing dbt model SQL: {sql_path}"

    fact_req = next(m for m in schema_cfg["models"] if m["name"] == "fact_requests")
    all_tests = [t for col in fact_req["columns"] for t in col.get("tests", [])]
    assert "unique" in all_tests
    assert "not_null" in all_tests
    assert any(isinstance(t, dict) and "relationships" in t for t in all_tests)
