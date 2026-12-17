from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pymongo.errors import DuplicateKeyError

from services.api.db import get_db
from services.api.metrics import DOMAIN_EVENTS_TOTAL
from services.api.models import (
    PaginatedResponse,
    SearchEventCreate,
    SearchEventOut,
    new_id,
    utc_now,
)

router = APIRouter(prefix="/api/v1/search-events", tags=["search_events"])


@router.post("", response_model=SearchEventOut, status_code=status.HTTP_201_CREATED)
async def create_search_event(
    payload: SearchEventCreate,
    db: Any = Depends(get_db),
) -> SearchEventOut:
    now = utc_now()
    event_id = payload.event_id or new_id("evt")
    doc = {
        "event_id": event_id,
        "session_id": payload.session_id,
        "query_text": payload.query_text,
        "filters": payload.filters,
        "part_id": payload.part_id,
        "class_id": payload.class_id,
        "result_count": payload.result_count,
        "latency_ms": payload.latency_ms,
        "created_at": now,
    }
    try:
        await db["search_events"].insert_one(doc)
    except DuplicateKeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Search event '{event_id}' already exists",
        ) from exc

    DOMAIN_EVENTS_TOTAL.labels(collection="search_events", action="create").inc()
    return SearchEventOut.model_validate(doc)


@router.get("", response_model=PaginatedResponse[SearchEventOut])
async def list_search_events(
    part_id: str | None = Query(default=None),
    class_id: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: Any = Depends(get_db),
) -> PaginatedResponse[SearchEventOut]:
    query: dict[str, Any] = {}
    if part_id is not None:
        query["part_id"] = part_id
    if class_id is not None:
        query["class_id"] = class_id

    col = db["search_events"]
    total = await col.count_documents(query)
    cursor = col.find(query).sort("created_at", -1).skip(offset).limit(limit)
    docs = await cursor.to_list(length=limit)
    return PaginatedResponse[SearchEventOut](
        items=[SearchEventOut.model_validate(d) for d in docs],
        total=total,
        limit=limit,
        offset=offset,
    )
