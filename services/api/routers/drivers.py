from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pymongo.errors import DuplicateKeyError

from services.api.db import get_db
from services.api.metrics import DOMAIN_EVENTS_TOTAL
from services.api.models import (
    DriverCreate,
    DriverOut,
    DriverStatus,
    DriverUpdate,
    PaginatedResponse,
    new_id,
    utc_now,
)

router = APIRouter(prefix="/api/v1/drivers", tags=["drivers"])


@router.post("", response_model=DriverOut, status_code=status.HTTP_201_CREATED)
async def create_driver(
    payload: DriverCreate,
    db: Any = Depends(get_db),
) -> DriverOut:
    now = utc_now()
    driver_id = payload.driver_id or new_id("drv")
    doc = {
        "driver_id": driver_id,
        "name": payload.name,
        "phone": payload.phone,
        "status": payload.status.value,
        "rating": payload.rating,
        "vehicle_type": payload.vehicle_type,
        "service_regions": payload.service_regions,
        "skills": payload.skills,
        "current_location": payload.current_location.model_dump(),
        "created_at": now,
        "updated_at": now,
    }
    try:
        await db["drivers"].insert_one(doc)
    except DuplicateKeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Driver '{driver_id}' already exists",
        ) from exc

    DOMAIN_EVENTS_TOTAL.labels(collection="drivers", action="create").inc()
    return DriverOut.model_validate(doc)


@router.get("", response_model=PaginatedResponse[DriverOut])
async def list_drivers(
    status_filter: DriverStatus | None = Query(default=None, alias="status"),
    region: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Any = Depends(get_db),
) -> PaginatedResponse[DriverOut]:
    query: dict[str, Any] = {}
    if status_filter is not None:
        query["status"] = status_filter.value
    if region is not None:
        query["service_regions"] = region

    col = db["drivers"]
    total = await col.count_documents(query)
    cursor = col.find(query).sort("rating", -1).skip(offset).limit(limit)
    docs = await cursor.to_list(length=limit)
    return PaginatedResponse[DriverOut](
        items=[DriverOut.model_validate(d) for d in docs],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{driver_id}", response_model=DriverOut)
async def get_driver(
    driver_id: str,
    db: Any = Depends(get_db),
) -> DriverOut:
    doc = await db["drivers"].find_one({"driver_id": driver_id})
    if doc is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Driver '{driver_id}' not found",
        )
    return DriverOut.model_validate(doc)


@router.patch("/{driver_id}", response_model=DriverOut)
async def update_driver(
    driver_id: str,
    payload: DriverUpdate,
    db: Any = Depends(get_db),
) -> DriverOut:
    col = db["drivers"]
    existing = await col.find_one({"driver_id": driver_id})
    if existing is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Driver '{driver_id}' not found",
        )

    updates = payload.model_dump(exclude_none=True)
    if "status" in updates:
        updates["status"] = updates["status"].value
    updates["updated_at"] = utc_now()

    await col.update_one({"driver_id": driver_id}, {"$set": updates})
    updated = await col.find_one({"driver_id": driver_id})
    DOMAIN_EVENTS_TOTAL.labels(collection="drivers", action="update").inc()
    return DriverOut.model_validate(updated)


@router.delete("/{driver_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_driver(
    driver_id: str,
    db: Any = Depends(get_db),
) -> Response:
    result = await db["drivers"].delete_one({"driver_id": driver_id})
    if result.deleted_count == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Driver '{driver_id}' not found",
        )
    DOMAIN_EVENTS_TOTAL.labels(collection="drivers", action="delete").inc()
    return Response(status_code=status.HTTP_204_NO_CONTENT)
