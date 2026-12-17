from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

PART_CLASSES: list[tuple[str, str, str]] = [
    ("cls_battery", "Batteries", "12V AGM, EFB, and flooded automotive batteries"),
    ("cls_tires", "Tires & Wheels", "All-season, spare, and run-flat tires"),
    ("cls_brakes", "Brakes", "Brake pads, rotors, calipers, and sensors"),
    ("cls_alternator", "Alternators", "OEM and remanufactured alternators"),
    ("cls_starter", "Starter Motors", "High-torque starter assemblies"),
    ("cls_belts", "Belts & Hoses", "Serpentine belts, timing belts, radiator hoses"),
    ("cls_lighting", "Lighting", "LED/HID headlights, taillights, fuses"),
    ("cls_fluids", "Fluids & Oils", "Engine oil, coolant, brake fluid, transmission fluid"),
    ("cls_filters", "Filters", "Oil, air, cabin, and fuel filters"),
    ("cls_ignition", "Ignition", "Spark plugs, ignition coils, relays"),
    ("cls_suspension", "Suspension", "Struts, control arms, wheel bearings"),
    ("cls_recovery", "Towing & Recovery", "Straps, wheel locks, emergency jump packs"),
]

BRANDS = ["Bosch", "Denso", "ACDelco", "Brembo", "Michelin", "NGK", "Optima", "Gates", "MOOG"]

VEHICLES: list[tuple[str, str]] = [
    ("Toyota", "Camry"),
    ("Toyota", "RAV4"),
    ("Honda", "Civic"),
    ("Honda", "CR-V"),
    ("Ford", "F-150"),
    ("Ford", "Explorer"),
    ("Chevrolet", "Silverado"),
    ("Hyundai", "Tucson"),
    ("Nissan", "Altima"),
    ("Subaru", "Outback"),
    ("BMW", "330i"),
    ("Kia", "Sorento"),
]

ISSUE_TYPES: list[tuple[str, float, str]] = [
    ("dead_battery", 0.28, "cls_battery"),
    ("flat_tire", 0.25, "cls_tires"),
    ("tow_needed", 0.16, "cls_recovery"),
    ("lockout", 0.10, "cls_recovery"),
    ("engine_overheat", 0.08, "cls_fluids"),
    ("alternator_fault", 0.05, "cls_alternator"),
    ("brake_failure", 0.04, "cls_brakes"),
    ("starter_failure", 0.04, "cls_starter"),
]

CITIES: list[tuple[str, str, float, float]] = [
    ("San Francisco", "CA", -122.4194, 37.7749),
    ("Los Angeles", "CA", -118.2437, 34.0522),
    ("Seattle", "WA", -122.3321, 47.6062),
    ("Austin", "TX", -97.7431, 30.2672),
    ("Denver", "CO", -104.9903, 39.7392),
    ("Chicago", "IL", -87.6298, 41.8781),
    ("Atlanta", "GA", -84.3880, 33.7490),
    ("Miami", "FL", -80.1918, 25.7617),
]

DRIVER_FIRST = [
    "Alex",
    "Jordan",
    "Sam",
    "Casey",
    "Taylor",
    "Morgan",
    "Riley",
    "Devon",
    "Chris",
    "Avery",
]
DRIVER_LAST = [
    "Ramirez",
    "Patel",
    "Kim",
    "Brooks",
    "Nguyen",
    "Carter",
    "Singh",
    "Reed",
    "Diaz",
    "Cole",
]
DRIVER_VEHICLES = [
    "Flatbed Tow Truck",
    "Wheel-Lift Tow Truck",
    "Mobile Service Van",
    "Battery Response Unit",
]
DRIVER_SKILLS = ["towing", "battery_swap", "tire_change", "lockout", "diagnostics", "brake_repair"]
PRIORITIES = ["low", "normal", "high", "urgent"]
PRIORITY_WEIGHTS = [0.15, 0.55, 0.22, 0.08]


@dataclass(frozen=True)
class CatalogContext:
    class_ids: list[str]
    part_ids_by_class: dict[str, list[str]]
    all_part_ids: list[str]
    driver_ids: list[str]


class DomainDataFactory:
    """Deterministic generator for roadside-assistance and car-part synthetic datasets."""

    def __init__(self, seed: int = 42, base_time: datetime | None = None) -> None:
        self.rng = random.Random(seed)
        self.base_time = base_time or datetime.now(UTC)

    def _jitter_location(self) -> dict[str, Any]:
        city, region, lon, lat = self.rng.choice(CITIES)
        return {
            "type": "Point",
            "coordinates": [
                round(lon + self.rng.uniform(-0.18, 0.18), 6),
                round(lat + self.rng.uniform(-0.18, 0.18), 6),
            ],
            "city": city,
            "region": region,
        }

    def generate_classes(self, count: int = 12) -> list[dict[str, Any]]:
        now = self.base_time
        selected = PART_CLASSES[: max(1, min(count, len(PART_CLASSES)))]
        return [
            {
                "class_id": cid,
                "name": name,
                "parent_class_id": None,
                "description": desc,
                "created_at": now,
                "updated_at": now,
            }
            for cid, name, desc in selected
        ]

    def generate_parts(
        self, class_docs: list[dict[str, Any]], count: int = 250
    ) -> list[dict[str, Any]]:
        now = self.base_time
        parts: list[dict[str, Any]] = []
        for idx in range(1, count + 1):
            cls_doc = class_docs[(idx - 1) % len(class_docs)]
            brand = self.rng.choice(BRANDS)
            part_id = f"prt_{idx:06d}"
            sku = f"{brand[:3].upper()}-{cls_doc['class_id'][4:7].upper()}-{idx:05d}"
            price = round(self.rng.uniform(14.99, 489.99), 2)
            parts.append(
                {
                    "part_id": part_id,
                    "sku": sku,
                    "name": f"{brand} {cls_doc['name']} Pro-{idx % 97:02d}",
                    "brand": brand,
                    "class_id": cls_doc["class_id"],
                    "unit_price": price,
                    "stock_qty": self.rng.randint(0, 180),
                    "attributes": {
                        "oem_code": f"OEM-{self.rng.randint(100000, 999999)}",
                        "warranty_months": self.rng.choice([12, 24, 36, 60]),
                        "weight_kg": round(self.rng.uniform(0.3, 24.5), 2),
                    },
                    "created_at": now,
                    "updated_at": now,
                }
            )
        return parts

    def generate_drivers(self, count: int = 100) -> list[dict[str, Any]]:
        now = self.base_time
        drivers: list[dict[str, Any]] = []
        for idx in range(1, count + 1):
            loc = self._jitter_location()
            first = self.rng.choice(DRIVER_FIRST)
            last = self.rng.choice(DRIVER_LAST)
            drivers.append(
                {
                    "driver_id": f"drv_{idx:05d}",
                    "name": f"{first} {last}",
                    "phone": f"+1-555-{self.rng.randint(100, 999)}-{self.rng.randint(1000, 9999)}",
                    "status": self.rng.choices(
                        ["available", "busy", "offline"], weights=[0.55, 0.35, 0.10]
                    )[0],
                    "rating": round(self.rng.uniform(3.9, 5.0), 2),
                    "vehicle_type": self.rng.choice(DRIVER_VEHICLES),
                    "service_regions": [loc["region"]],
                    "skills": self.rng.sample(DRIVER_SKILLS, k=self.rng.randint(2, 4)),
                    "current_location": loc,
                    "created_at": now,
                    "updated_at": now,
                }
            )
        return drivers

    def build_catalog(
        self,
        num_classes: int = 12,
        num_parts: int = 250,
        num_drivers: int = 100,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], CatalogContext]:
        classes = self.generate_classes(num_classes)
        parts = self.generate_parts(classes, num_parts)
        drivers = self.generate_drivers(num_drivers)
        part_ids_by_class: dict[str, list[str]] = {}
        for part in parts:
            part_ids_by_class.setdefault(part["class_id"], []).append(part["part_id"])
        ctx = CatalogContext(
            class_ids=[c["class_id"] for c in classes],
            part_ids_by_class=part_ids_by_class,
            all_part_ids=[p["part_id"] for p in parts],
            driver_ids=[d["driver_id"] for d in drivers],
        )
        return classes, parts, drivers, ctx

    def generate_service_request(
        self,
        seq: int,
        ctx: CatalogContext,
        lookback_days: int = 30,
    ) -> dict[str, Any]:
        issue_names = [i[0] for i in ISSUE_TYPES]
        issue_weights = [i[1] for i in ISSUE_TYPES]
        issue_class_map = {i[0]: i[2] for i in ISSUE_TYPES}

        issue_type = self.rng.choices(issue_names, weights=issue_weights)[0]
        target_class = issue_class_map[issue_type]
        candidate_parts = ctx.part_ids_by_class.get(target_class) or ctx.all_part_ids
        part_ids = (
            self.rng.sample(candidate_parts, k=min(len(candidate_parts), self.rng.randint(1, 2)))
            if self.rng.random() < 0.72
            else []
        )

        created_at = self.base_time - timedelta(
            seconds=self.rng.randint(0, max(60, lookback_days * 86400))
        )
        final_status = self.rng.choices(
            ["completed", "in_progress", "arrived", "dispatched", "created", "cancelled"],
            weights=[0.64, 0.08, 0.06, 0.08, 0.06, 0.08],
        )[0]

        driver_id = self.rng.choice(ctx.driver_ids) if final_status != "created" else None
        status_history: list[dict[str, Any]] = [
            {"status": "created", "changed_at": created_at, "note": "Customer opened ticket"}
        ]
        cursor_time = created_at
        response_time_sec: int | None = None

        progression = {
            "created": [],
            "dispatched": ["dispatched"],
            "arrived": ["dispatched", "arrived"],
            "in_progress": ["dispatched", "arrived", "in_progress"],
            "completed": ["dispatched", "arrived", "in_progress", "completed"],
            "cancelled": ["dispatched", "cancelled"] if driver_id else ["cancelled"],
        }[final_status]

        for step in progression:
            delta_sec = (
                self.rng.randint(120, 1800) if step == "arrived" else self.rng.randint(45, 900)
            )
            cursor_time = cursor_time + timedelta(seconds=delta_sec)
            if step == "arrived":
                response_time_sec = int((cursor_time - created_at).total_seconds())
            status_history.append(
                {"status": step, "changed_at": cursor_time, "note": f"Transitioned to {step}"}
            )

        make, model = self.rng.choice(VEHICLES)
        return {
            "request_id": f"req_{seq:08d}",
            "customer_id": f"cust_{self.rng.randint(1, 250000):06d}",
            "vehicle": {
                "make": make,
                "model": model,
                "year": self.rng.randint(2008, 2026),
            },
            "issue_type": issue_type,
            "status": final_status,
            "priority": self.rng.choices(PRIORITIES, weights=PRIORITY_WEIGHTS)[0],
            "driver_id": driver_id,
            "part_ids": part_ids,
            "location": self._jitter_location(),
            "status_history": status_history,
            "response_time_sec": response_time_sec,
            "estimated_cost": round(self.rng.uniform(45.0, 520.0), 2),
            "created_at": created_at,
            "updated_at": cursor_time,
        }

    def generate_search_event(
        self,
        seq: int,
        ctx: CatalogContext,
        lookback_days: int = 30,
    ) -> dict[str, Any]:
        class_id = self.rng.choice(ctx.class_ids)
        candidate_parts = ctx.part_ids_by_class.get(class_id) or ctx.all_part_ids
        clicked_part = self.rng.choice(candidate_parts) if self.rng.random() < 0.68 else None
        brand_filter = self.rng.choice(BRANDS) if self.rng.random() < 0.4 else None
        make, model = self.rng.choice(VEHICLES)
        query_text = f"{make} {model} {class_id.replace('cls_', '')}"
        created_at = self.base_time - timedelta(
            seconds=self.rng.randint(0, max(60, lookback_days * 86400))
        )

        return {
            "event_id": f"evt_{seq:09d}",
            "session_id": f"sess_{self.rng.randint(1, 500000):07d}",
            "query_text": query_text,
            "filters": {"brand": brand_filter} if brand_filter else {},
            "part_id": clicked_part,
            "class_id": class_id,
            "result_count": self.rng.randint(0, 48),
            "latency_ms": round(self.rng.uniform(6.0, 185.0), 2),
            "created_at": created_at,
        }
