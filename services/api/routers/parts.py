from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from pymongo.errors import DuplicateKeyError

from services.api.db import get_db
from services.api.metrics import DOMAIN_EVENTS_TOTAL
from services.api.models import (
    PaginatedResponse,
    PartClassCreate,
    PartClassOut,
    PartCreate,
    PartOut,
    PartUpdate,
    new_id,
    utc_now,
)

parts_router = APIRouter(prefix="/api/v1/parts", tags=["parts"])
classes_router = APIRouter(prefix="/api/v1/classes", tags=["classes"])


@classes_router.post("", response_model=PartClassOut, status_code=status.HTTP_201_CREATED)
async def create_part_class(
    payload: PartClassCreate,
    db: Any = Depends(get_db),
) -> PartClassOut:
    now = utc_now()
    class_id = payload.class_id or new_id("cls")
    doc = {
        "class_id": class_id,
        "name": payload.name,
        "parent_class_id": payload.parent_class_id,
        "description": payload.description,
        "created_at": now,
        "updated_at": now,
    }
    try:
        await db["classes"].insert_one(doc)
    except DuplicateKeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Part class '{class_id}' already exists",
        ) from exc

    DOMAIN_EVENTS_TOTAL.labels(collection="classes", action="create").inc()
    return PartClassOut.model_validate(doc)


@classes_router.get("", response_model=PaginatedResponse[PartClassOut])
async def list_part_classes(
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Any = Depends(get_db),
) -> PaginatedResponse[PartClassOut]:
    col = db["classes"]
    total = await col.count_documents({})
    cursor = col.find({}).sort("name", 1).skip(offset).limit(limit)
    docs = await cursor.to_list(length=limit)
    return PaginatedResponse[PartClassOut](
        items=[PartClassOut.model_validate(d) for d in docs],
        total=total,
        limit=limit,
        offset=offset,
    )


@parts_router.post("", response_model=PartOut, status_code=status.HTTP_201_CREATED)
async def create_part(
    payload: PartCreate,
    db: Any = Depends(get_db),
) -> PartOut:
    now = utc_now()
    part_id = payload.part_id or new_id("prt")
    doc = {
        "part_id": part_id,
        "sku": payload.sku,
        "name": payload.name,
        "brand": payload.brand,
        "class_id": payload.class_id,
        "unit_price": payload.unit_price,
        "stock_qty": payload.stock_qty,
        "attributes": payload.attributes,
        "created_at": now,
        "updated_at": now,
    }
    try:
        await db["parts"].insert_one(doc)
    except DuplicateKeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Part '{part_id}' or SKU '{payload.sku}' already exists",
        ) from exc

    DOMAIN_EVENTS_TOTAL.labels(collection="parts", action="create").inc()
    return PartOut.model_validate(doc)


@parts_router.get("", response_model=PaginatedResponse[PartOut])
async def list_parts(
    class_id: str | None = Query(default=None),
    brand: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Any = Depends(get_db),
) -> PaginatedResponse[PartOut]:
    query: dict[str, Any] = {}
    if class_id is not None:
        query["class_id"] = class_id
    if brand is not None:
        query["brand"] = brand

    col = db["parts"]
    total = await col.count_documents(query)
    cursor = col.find(query).sort("updated_at", -1).skip(offset).limit(limit)
    docs = await cursor.to_list(length=limit)
    return PaginatedResponse[PartOut](
        items=[PartOut.model_validate(d) for d in docs],
        total=total,
        limit=limit,
        offset=offset,
    )


@parts_router.get("/{part_id}", response_model=PartOut)
async def get_part(
    part_id: str,
    db: Any = Depends(get_db),
) -> PartOut:
    doc = await db["parts"].find_one({"part_id": part_id})
    if doc is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Part '{part_id}' not found",
        )
    return PartOut.model_validate(doc)


@parts_router.patch("/{part_id}", response_model=PartOut)
async def update_part(
    part_id: str,
    payload: PartUpdate,
    db: Any = Depends(get_db),
) -> PartOut:
    col = db["parts"]
    existing = await col.find_one({"part_id": part_id})
    if existing is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Part '{part_id}' not found",
        )

    updates = payload.model_dump(exclude_none=True)
    updates["updated_at"] = utc_now()
    await col.update_one({"part_id": part_id}, {"$set": updates})
    updated = await col.find_one({"part_id": part_id})
    DOMAIN_EVENTS_TOTAL.labels(collection="parts", action="update").inc()
    return PartOut.model_validate(updated)


@parts_router.delete("/{part_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_part(
    part_id: str,
    db: Any = Depends(get_db),
) -> Response:
    result = await db["parts"].delete_one({"part_id": part_id})
    if result.deleted_count == 0:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Part '{part_id}' not found",
        )
    DOMAIN_EVENTS_TOTAL.labels(collection="parts", action="delete").inc()
    return Response(status_code=status.HTTP_204_NO_CONTENT)
