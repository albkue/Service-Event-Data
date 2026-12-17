from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

VALID_OPS = frozenset({"c", "r", "u", "d"})

COLLECTION_BUSINESS_KEYS: dict[str, str] = {
    "service_requests": "request_id",
    "drivers": "driver_id",
    "parts": "part_id",
    "search_events": "event_id",
    "classes": "class_id",
}

COLLECTION_REQUIRED_FIELDS: dict[str, tuple[str, ...]] = {
    "service_requests": ("request_id", "customer_id", "issue_type", "status"),
    "drivers": ("driver_id", "name", "status"),
    "parts": ("part_id", "sku", "class_id"),
    "search_events": ("event_id", "session_id", "query_text"),
    "classes": ("class_id", "name"),
}


@dataclass(frozen=True)
class BronzeRecord:
    collection: str
    op: str
    business_key: str
    event_ts: str
    ingested_at: str
    dt: str
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    after_json: str | None
    before_json: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "collection": self.collection,
            "op": self.op,
            "business_key": self.business_key,
            "event_ts": self.event_ts,
            "ingested_at": self.ingested_at,
            "dt": self.dt,
            "kafka_topic": self.kafka_topic,
            "kafka_partition": self.kafka_partition,
            "kafka_offset": self.kafka_offset,
            "after_json": self.after_json,
            "before_json": self.before_json,
        }


@dataclass(frozen=True)
class DeadLetterRecord:
    dlq_topic: str
    source_topic: str
    kafka_partition: int
    kafka_offset: int
    error_reason: str
    raw_payload: str | None
    failed_at: str

    def to_json(self) -> str:
        return json.dumps(
            {
                "source_topic": self.source_topic,
                "kafka_partition": self.kafka_partition,
                "kafka_offset": self.kafka_offset,
                "error_reason": self.error_reason,
                "raw_payload": self.raw_payload,
                "failed_at": self.failed_at,
            },
            separators=(",", ":"),
        )


def _collection_from_topic(topic: str) -> str | None:
    parts = topic.split(".")
    if len(parts) >= 3 and parts[-1] in COLLECTION_BUSINESS_KEYS:
        return parts[-1]
    return None


def _parse_json_doc(raw: Any) -> dict[str, Any] | None:
    if raw is None:
        return None
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    return None


def _ms_to_iso_and_dt(ts_ms: int | None, fallback: datetime) -> tuple[str, str]:
    if ts_ms is not None and ts_ms > 0:
        dt_obj = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
    else:
        dt_obj = fallback
    return dt_obj.isoformat(), dt_obj.strftime("%Y-%m-%d")


def _make_dlq(
    topic: str,
    partition: int,
    offset: int,
    reason: str,
    raw_text: str | None,
    now: datetime,
    collection_hint: str | None = None,
) -> DeadLetterRecord:
    col = collection_hint or _collection_from_topic(topic) or "unknown"
    return DeadLetterRecord(
        dlq_topic=f"ops.dlq.{col}",
        source_topic=topic,
        kafka_partition=partition,
        kafka_offset=offset,
        error_reason=reason,
        raw_payload=raw_text,
        failed_at=now.isoformat(),
    )


def parse_and_validate_cdc_record(
    raw_value: str | bytes | None,
    topic: str,
    partition: int,
    offset: int,
    kafka_ts_ms: int | None = None,
    now: datetime | None = None,
) -> tuple[BronzeRecord | None, DeadLetterRecord | None]:
    """Parse a Debezium MongoDB CDC message into either a valid BronzeRecord or a DeadLetterRecord.

    Guarantees FR-11: malformed or contract-violating records are never silently dropped.
    """
    ts_now = now or datetime.now(UTC)

    if raw_value is None:
        # Debezium emits null-value tombstones immediately after delete events for log compaction.
        return None, None

    raw_text = (
        raw_value.decode("utf-8", errors="replace") if isinstance(raw_value, bytes) else raw_value
    )
    if not raw_text.strip():
        return None, _make_dlq(topic, partition, offset, "empty_payload", raw_text, ts_now)

    try:
        envelope = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        return None, _make_dlq(
            topic, partition, offset, f"invalid_json: {exc.msg}", raw_text, ts_now
        )

    if not isinstance(envelope, dict):
        return None, _make_dlq(topic, partition, offset, "envelope_not_object", raw_text, ts_now)

    payload = envelope.get("payload", envelope)
    if not isinstance(payload, dict):
        return None, _make_dlq(topic, partition, offset, "payload_not_object", raw_text, ts_now)

    op = payload.get("op")
    if op not in VALID_OPS:
        return None, _make_dlq(topic, partition, offset, f"unsupported_op:{op}", raw_text, ts_now)

    source = payload.get("source") if isinstance(payload.get("source"), dict) else {}
    collection = source.get("collection") or _collection_from_topic(topic)
    if collection not in COLLECTION_BUSINESS_KEYS:
        return None, _make_dlq(
            topic, partition, offset, f"unknown_collection:{collection}", raw_text, ts_now
        )

    try:
        after_doc = _parse_json_doc(payload.get("after"))
        before_doc = _parse_json_doc(payload.get("before"))
    except json.JSONDecodeError as exc:
        return None, _make_dlq(
            topic,
            partition,
            offset,
            f"invalid_nested_document_json: {exc.msg}",
            raw_text,
            ts_now,
            collection_hint=collection,
        )

    key_field = COLLECTION_BUSINESS_KEYS[collection]
    if op == "d":
        active_doc = before_doc or _parse_json_doc(payload.get("filter"))
        if not active_doc:
            return None, _make_dlq(
                topic,
                partition,
                offset,
                "delete_missing_before_or_filter",
                raw_text,
                ts_now,
                collection_hint=collection,
            )
        business_key = active_doc.get(key_field) or str(active_doc.get("_id", ""))
    else:
        if not after_doc:
            return None, _make_dlq(
                topic,
                partition,
                offset,
                "upsert_missing_after_document",
                raw_text,
                ts_now,
                collection_hint=collection,
            )
        missing = [
            f
            for f in COLLECTION_REQUIRED_FIELDS[collection]
            if after_doc.get(f) is None or after_doc.get(f) == ""
        ]
        if missing:
            return None, _make_dlq(
                topic,
                partition,
                offset,
                f"missing_required_fields:{','.join(missing)}",
                raw_text,
                ts_now,
                collection_hint=collection,
            )
        business_key = str(after_doc[key_field])

    if not business_key:
        return None, _make_dlq(
            topic,
            partition,
            offset,
            f"missing_business_key:{key_field}",
            raw_text,
            ts_now,
            collection_hint=collection,
        )

    ts_ms = payload.get("ts_ms") or kafka_ts_ms
    event_ts, dt_str = _ms_to_iso_and_dt(ts_ms if isinstance(ts_ms, int) else None, ts_now)

    bronze = BronzeRecord(
        collection=collection,
        op=op,
        business_key=business_key,
        event_ts=event_ts,
        ingested_at=ts_now.isoformat(),
        dt=dt_str,
        kafka_topic=topic,
        kafka_partition=partition,
        kafka_offset=offset,
        after_json=json.dumps(after_doc, separators=(",", ":")) if after_doc is not None else None,
        before_json=json.dumps(before_doc, separators=(",", ":"))
        if before_doc is not None
        else None,
    )
    return bronze, None
