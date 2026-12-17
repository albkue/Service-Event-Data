from __future__ import annotations

from datetime import UTC, datetime

from services.api.models import (
    DriverOut,
    PartClassOut,
    PartOut,
    SearchEventOut,
    ServiceRequestOut,
)
from services.generator.factory import DomainDataFactory


def test_factory_deterministic_output() -> None:
    fixed_time = datetime(2026, 12, 17, 12, 0, 0, tzinfo=UTC)
    f1 = DomainDataFactory(seed=123, base_time=fixed_time)
    f2 = DomainDataFactory(seed=123, base_time=fixed_time)

    c1, p1, d1, ctx1 = f1.build_catalog(num_classes=6, num_parts=20, num_drivers=10)
    c2, p2, d2, ctx2 = f2.build_catalog(num_classes=6, num_parts=20, num_drivers=10)

    assert c1 == c2
    assert p1 == p2
    assert d1 == d2
    assert f1.generate_service_request(1, ctx1) == f2.generate_service_request(1, ctx2)
    assert f1.generate_search_event(1, ctx1) == f2.generate_search_event(1, ctx2)


def test_generated_documents_conform_to_api_schemas() -> None:
    factory = DomainDataFactory(seed=7)
    classes, parts, drivers, ctx = factory.build_catalog(num_classes=5, num_parts=15, num_drivers=8)

    for doc in classes:
        PartClassOut.model_validate(doc)
    for doc in parts:
        PartOut.model_validate(doc)
    for doc in drivers:
        DriverOut.model_validate(doc)

    for seq in range(1, 51):
        req = factory.generate_service_request(seq, ctx)
        validated_req = ServiceRequestOut.model_validate(req)
        assert len(validated_req.status_history) >= 1
        assert validated_req.status_history[-1].status == validated_req.status

        evt = factory.generate_search_event(seq, ctx)
        SearchEventOut.model_validate(evt)
