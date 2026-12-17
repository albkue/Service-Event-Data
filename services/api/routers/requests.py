from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pymongo.errors import DuplicateKeyError

from services.api.db import get_db
from services.api.metrics import DOMAIN_EVENTS_TOTAL
from services.api.models import (
    PaginatedResponse,
    RequestStatus,
    ServiceRequestCreate,
    ServiceRequestOut,
    ServiceRequestUpdate,
    StatusHistoryEntry,
    StatusTransitionRequest,
    new_id,
    utc_now,
)

router = APIRouter(prefix="/api/v1/requests", tags=["service_requests"])


@router.post("", response_model=ServiceRequestOut, status_code=status.HTTP_201_CREATED)
async def create_service_request(
    payload: ServiceRequestCreate,
    db: Any = Depends(get_db),
) -> ServiceRequestOut:
    now = utc_now()
    request_id = payload.request_id or new_id("req")
    initial_status = RequestStatus.DISPATCHED if payload.driver_id else RequestStatus.CREATED
    doc = {
        "request_id": request_id,
        "customer_id": payload.customer_id,
        "vehicle": payload.vehicle.model_dump(),
        "issue_type": payload.issue_type,
        "status": initial_status.value,
        "priority": payload.priority.value,
        "driver_id": payload.driver_id,
        "part_ids": payload.part_ids,
        "location": payload.location.model_dump(),
        "status_history": [
            StatusHistoryEntry(
                status=initial_status,
                changed_at=now,
                note=payload.note or "Request created",
            ).model_dump()
        ],
        "response_time_sec": None,
        "estimated_cost": payload.estimated_cost,
        "created_at": now,
        "updated_at": now,
    }
    try:
        await db["service_requests"].insert_one(doc)
    except DuplicateKeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Service request '{request_id}' already exists",
        ) from exc

    DOMAIN_EVENTS_TOTAL.labels(collection="service_requests", action="create").inc()
    return ServiceRequestOut.model_validate(doc)


@router.get("", response_model=PaginatedResponse[ServiceRequestOut])
async def list_service_requests(
    status_filter: RequestStatus | None = Query(default=None, alias="status"),
    driver_id: str | None = Query(default=None),
    issue_type: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Any = Depends(get_db),
) -> PaginatedResponse[ServiceRequestOut]:
    query: dict[str, Any] = {}
    if status_filter is not None:
        query["status"] = status_filter.value
    if driver_id is not None:
        query["driver_id"] = driver_id
    if issue_type is not None:
        query["issue_type"] = issue_type

    col = db["service_requests"]
    total = await col.count_documents(query)
    cursor = col.find(query).sort("created_at", -1).skip(offset).limit(limit)
    docs = await cursor.to_list(length=limit)
    return PaginatedResponse[ServiceRequestOut](
        items=[ServiceRequestOut.model_validate(d) for d in docs],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{request_id}", response_model=ServiceRequestOut)
async def get_service_request(
    request_id: str,
    db: Any = Depends(get_db),
) -> ServiceRequestOut:
    doc = await db["service_requests"].find_one({"request_id": request_id})
    if doc is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Service request '{request_id}' not found",
        )
    return ServiceRequestOut.model_validate(doc)


@router.patch("/{request_id}", response_model=ServiceRequestOut)
async def update_service_request(
    request_id: str,
    payload: ServiceRequestUpdate,
    db: Any = Depends(get_db),
) -> ServiceRequestOut:
    col = db["service_requests"]
    existing = await col.find_one({"request_id": request_id})
    if existing is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Service request '{request_id}' not found",
        )

    now = utc_now()
    updates = payload.model_dump(exclude_none=True, exclude={"note"})
    if "status" in updates:
        updates["status"] = updates["status"].value
    if "priority" in updates:
        updates["priority"] = updates["priority"].value
    updates["updated_at"] = now

    update_ops: dict[str, Any] = {"$set": updates}
    if payload.status is not None and payload.status.value != existing.get("status"):
        entry = StatusHistoryEntry(
            status=payload.status,
            changed_at=now,
            note=payload.note,
        ).model_dump()
        update_ops["$push"] = {"status_history": entry}
        if (
            payload.status == RequestStatus.ARRIVED
            and existing.get("response_time_sec") is None
            and "response_time_sec" not in updates
        ):
            created_at = existing["created_at"]
            updates["response_time_sec"] = max(0, int((now - created_at).total_seconds()))

    await col.update_one({"request_id": request_id}, update_ops)
    updated = await col.find_one({"request_id": request_id})
    DOMAIN_EVENTS_TOTAL.labels(collection="service_requests", action="update").inc()
    return ServiceRequestOut.model_validate(updated)


@router.post("/{request_id}/status", response_model=ServiceRequestOut)
async def transition_request_status(
    request_id: str,
    payload: StatusTransitionRequest,
    db: Any = Depends(get_db),
) -> ServiceRequestOut:
    update_payload = ServiceRequestUpdate(
        status=payload.status,
        driver_id=payload.driver_id,
        note=payload.note,
    )
    return await update_service_request(request_id=request_id, payload=update_payload, db=db)


@router.delete("/{request_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_service_request(
    request_id: str,
    db: Any = Depends(get_db),
) -> Response:
    result = await db["service_requests"].delete_one({"request_id": request_id})
    if result.deleted_count == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Service request '{request_id}' not found",
        )
    DOMAIN_EVENTS_TOTAL.labels(collection="service_requests", action="delete").inc()
    return Response(status_code=status.HTTP_204_NO_CONTENT)
