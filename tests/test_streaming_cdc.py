from __future__ import annotations

import json
from datetime import UTC, datetime

from pipelines.streaming.schemas import parse_and_validate_cdc_record


def test_parse_valid_insert_cdc_envelope() -> None:
    after_doc = {
        "_id": {"$oid": "676100000000000000000001"},
        "request_id": "req_0001",
        "customer_id": "cust_1",
        "issue_type": "dead_battery",
        "status": "created",
    }
    envelope = json.dumps(
        {
            "op": "c",
            "ts_ms": 1797465600000,
            "source": {"collection": "service_requests"},
            "after": json.dumps(after_doc),
            "before": None,
        }
    )

    bronze, dlq = parse_and_validate_cdc_record(
        raw_value=envelope,
        topic="ops.roadside_ops.service_requests",
        partition=0,
        offset=42,
    )
    assert dlq is None
    assert bronze is not None
    assert bronze.collection == "service_requests"
    assert bronze.op == "c"
    assert bronze.business_key == "req_0001"
    assert bronze.kafka_offset == 42
    assert bronze.after_json is not None


def test_parse_valid_delete_and_tombstone() -> None:
    delete_env = json.dumps(
        {
            "op": "d",
            "ts_ms": 1797465605000,
            "source": {"collection": "parts"},
            "before": json.dumps({"part_id": "prt_001", "sku": "BOS-1", "class_id": "cls_battery"}),
            "after": None,
        }
    )
    bronze, dlq = parse_and_validate_cdc_record(
        raw_value=delete_env,
        topic="ops.roadside_ops.parts",
        partition=1,
        offset=7,
    )
    assert dlq is None
    assert bronze is not None
    assert bronze.op == "d"
    assert bronze.business_key == "prt_001"

    # Null tombstone emitted by Debezium after delete is safely ignored
    t_bronze, t_dlq = parse_and_validate_cdc_record(
        raw_value=None,
        topic="ops.roadside_ops.parts",
        partition=1,
        offset=8,
    )
    assert t_bronze is None
    assert t_dlq is None


def test_malformed_json_routed_to_dlq() -> None:
    fixed_now = datetime(2026, 12, 17, 10, 0, tzinfo=UTC)
    bronze, dlq = parse_and_validate_cdc_record(
        raw_value="{not-valid-json",
        topic="ops.roadside_ops.drivers",
        partition=2,
        offset=99,
        now=fixed_now,
    )
    assert bronze is None
    assert dlq is not None
    assert dlq.dlq_topic == "ops.dlq.drivers"
    assert dlq.error_reason.startswith("invalid_json:")


def test_missing_required_fields_routed_to_dlq() -> None:
    bad_env = json.dumps(
        {
            "op": "c",
            "source": {"collection": "service_requests"},
            "after": json.dumps({"request_id": "req_bad", "customer_id": "cust_1"}),
        }
    )
    bronze, dlq = parse_and_validate_cdc_record(
        raw_value=bad_env,
        topic="ops.roadside_ops.service_requests",
        partition=0,
        offset=10,
    )
    assert bronze is None
    assert dlq is not None
    assert dlq.dlq_topic == "ops.dlq.service_requests"
    assert "missing_required_fields" in dlq.error_reason
    assert "issue_type" in dlq.error_reason
    assert "status" in dlq.error_reason
