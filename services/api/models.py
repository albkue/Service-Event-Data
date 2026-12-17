from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Generic, TypeVar
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

T = TypeVar("T")


def utc_now() -> datetime:
    return datetime.now(UTC)


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex[:12]}"


class RequestStatus(StrEnum):
    CREATED = "created"
    DISPATCHED = "dispatched"
    ARRIVED = "arrived"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


class RequestPriority(StrEnum):
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"
    URGENT = "urgent"


class DriverStatus(StrEnum):
    AVAILABLE = "available"
    BUSY = "busy"
    OFFLINE = "offline"


class GeoLocation(BaseModel):
    type: str = Field(default="Point", pattern="^Point$")
    coordinates: tuple[float, float] = Field(
        ...,
        description="[longitude, latitude] in WGS84",
        examples=[[-122.4194, 37.7749]],
    )
    city: str | None = None
    region: str | None = None

    @field_validator("coordinates")
    @classmethod
    def validate_coordinates(cls, value: tuple[float, float]) -> tuple[float, float]:
        lon, lat = value
        if not (-180.0 <= lon <= 180.0):
            raise ValueError("Longitude must be between -180 and 180")
        if not (-90.0 <= lat <= 90.0):
            raise ValueError("Latitude must be between -90 and 90")
        return value


class VehicleInfo(BaseModel):
    make: str = Field(..., min_length=1, max_length=60)
    model: str = Field(..., min_length=1, max_length=60)
    year: int = Field(..., ge=1960, le=2035)


class StatusHistoryEntry(BaseModel):
    status: RequestStatus
    changed_at: datetime = Field(default_factory=utc_now)
    note: str | None = Field(default=None, max_length=300)


class PaginatedResponse(BaseModel, Generic[T]):
    items: list[T]
    total: int
    limit: int
    offset: int


# --- Part Classes ---
class PartClassCreate(BaseModel):
    class_id: str | None = Field(default=None, max_length=64)
    name: str = Field(..., min_length=1, max_length=120)
    parent_class_id: str | None = Field(default=None, max_length=64)
    description: str | None = Field(default=None, max_length=500)


class PartClassOut(BaseModel):
    model_config = ConfigDict(extra="ignore")

    class_id: str
    name: str
    parent_class_id: str | None = None
    description: str | None = None
    created_at: datetime
    updated_at: datetime


# --- Parts ---
class PartCreate(BaseModel):
    part_id: str | None = Field(default=None, max_length=64)
    sku: str = Field(..., min_length=2, max_length=64)
    name: str = Field(..., min_length=1, max_length=200)
    brand: str = Field(..., min_length=1, max_length=100)
    class_id: str = Field(..., min_length=1, max_length=64)
    unit_price: float = Field(..., ge=0.0)
    stock_qty: int = Field(default=0, ge=0)
    attributes: dict[str, Any] = Field(default_factory=dict)


class PartUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=200)
    brand: str | None = Field(default=None, min_length=1, max_length=100)
    class_id: str | None = Field(default=None, min_length=1, max_length=64)
    unit_price: float | None = Field(default=None, ge=0.0)
    stock_qty: int | None = Field(default=None, ge=0)
    attributes: dict[str, Any] | None = None


class PartOut(BaseModel):
    model_config = ConfigDict(extra="ignore")

    part_id: str
    sku: str
    name: str
    brand: str
    class_id: str
    unit_price: float
    stock_qty: int
    attributes: dict[str, Any]
    created_at: datetime
    updated_at: datetime


# --- Drivers ---
class DriverCreate(BaseModel):
    driver_id: str | None = Field(default=None, max_length=64)
    name: str = Field(..., min_length=1, max_length=120)
    phone: str = Field(..., min_length=5, max_length=32)
    status: DriverStatus = DriverStatus.AVAILABLE
    rating: float = Field(default=5.0, ge=1.0, le=5.0)
    vehicle_type: str = Field(..., min_length=1, max_length=80)
    service_regions: list[str] = Field(default_factory=list)
    skills: list[str] = Field(default_factory=list)
    current_location: GeoLocation


class DriverUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=120)
    phone: str | None = Field(default=None, min_length=5, max_length=32)
    status: DriverStatus | None = None
    rating: float | None = Field(default=None, ge=1.0, le=5.0)
    vehicle_type: str | None = Field(default=None, min_length=1, max_length=80)
    service_regions: list[str] | None = None
    skills: list[str] | None = None
    current_location: GeoLocation | None = None


class DriverOut(BaseModel):
    model_config = ConfigDict(extra="ignore")

    driver_id: str
    name: str
    phone: str
    status: DriverStatus
    rating: float
    vehicle_type: str
    service_regions: list[str]
    skills: list[str]
    current_location: GeoLocation
    created_at: datetime
    updated_at: datetime


# --- Service Requests ---
class ServiceRequestCreate(BaseModel):
    request_id: str | None = Field(default=None, max_length=64)
    customer_id: str = Field(..., min_length=1, max_length=64)
    vehicle: VehicleInfo
    issue_type: str = Field(..., min_length=1, max_length=80)
    priority: RequestPriority = RequestPriority.NORMAL
    driver_id: str | None = Field(default=None, max_length=64)
    part_ids: list[str] = Field(default_factory=list)
    location: GeoLocation
    estimated_cost: float | None = Field(default=None, ge=0.0)
    note: str | None = Field(default=None, max_length=300)


class ServiceRequestUpdate(BaseModel):
    status: RequestStatus | None = None
    priority: RequestPriority | None = None
    driver_id: str | None = Field(default=None, max_length=64)
    part_ids: list[str] | None = None
    response_time_sec: int | None = Field(default=None, ge=0)
    estimated_cost: float | None = Field(default=None, ge=0.0)
    note: str | None = Field(default=None, max_length=300)


class StatusTransitionRequest(BaseModel):
    status: RequestStatus
    driver_id: str | None = Field(default=None, max_length=64)
    note: str | None = Field(default=None, max_length=300)


class ServiceRequestOut(BaseModel):
    model_config = ConfigDict(extra="ignore")

    request_id: str
    customer_id: str
    vehicle: VehicleInfo
    issue_type: str
    status: RequestStatus
    priority: RequestPriority
    driver_id: str | None = None
    part_ids: list[str] = Field(default_factory=list)
    location: GeoLocation
    status_history: list[StatusHistoryEntry]
    response_time_sec: int | None = None
    estimated_cost: float | None = None
    created_at: datetime
    updated_at: datetime


# --- Search Events ---
class SearchEventCreate(BaseModel):
    event_id: str | None = Field(default=None, max_length=64)
    session_id: str = Field(..., min_length=1, max_length=64)
    query_text: str = Field(..., min_length=1, max_length=250)
    filters: dict[str, Any] = Field(default_factory=dict)
    part_id: str | None = Field(default=None, max_length=64)
    class_id: str | None = Field(default=None, max_length=64)
    result_count: int = Field(..., ge=0)
    latency_ms: float = Field(..., ge=0.0)


class SearchEventOut(BaseModel):
    model_config = ConfigDict(extra="ignore")

    event_id: str
    session_id: str
    query_text: str
    filters: dict[str, Any]
    part_id: str | None = None
    class_id: str | None = None
    result_count: int
    latency_ms: float
    created_at: datetime
