from __future__ import annotations

import argparse
import asyncio
import os
import time
from dataclasses import dataclass
from typing import Any

import httpx
from pymongo import AsyncMongoClient, UpdateOne
from pymongo.errors import BulkWriteError

from services.generator.factory import DomainDataFactory


@dataclass
class RunStats:
    mode: str
    classes_seeded: int
    parts_seeded: int
    drivers_seeded: int
    requests_generated: int
    search_events_generated: int
    elapsed_sec: float

    @property
    def total_events(self) -> int:
        return self.requests_generated + self.search_events_generated

    @property
    def events_per_sec(self) -> float:
        return self.total_events / self.elapsed_sec if self.elapsed_sec > 0 else 0.0


async def _upsert_catalog_mongo(
    db: Any,
    classes: list[dict[str, Any]],
    parts: list[dict[str, Any]],
    drivers: list[dict[str, Any]],
) -> None:
    if classes:
        await db["classes"].bulk_write(
            [
                UpdateOne({"class_id": c["class_id"]}, {"$setOnInsert": c}, upsert=True)
                for c in classes
            ],
            ordered=False,
        )
    if parts:
        await db["parts"].bulk_write(
            [UpdateOne({"part_id": p["part_id"]}, {"$setOnInsert": p}, upsert=True) for p in parts],
            ordered=False,
        )
    if drivers:
        await db["drivers"].bulk_write(
            [
                UpdateOne({"driver_id": d["driver_id"]}, {"$setOnInsert": d}, upsert=True)
                for d in drivers
            ],
            ordered=False,
        )


async def _insert_batch_idempotent(collection: Any, docs: list[dict[str, Any]]) -> None:
    if not docs:
        return
    try:
        await collection.insert_many(docs, ordered=False)
    except BulkWriteError as exc:
        # Ignore duplicate-key errors (code 11000) so generator replays remain idempotent (NFR-2).
        non_dup_errors = [e for e in exc.details.get("writeErrors", []) if e.get("code") != 11000]
        if non_dup_errors:
            raise


async def run_mongo_mode(
    mongo_uri: str,
    database_name: str,
    factory: DomainDataFactory,
    num_classes: int,
    num_parts: int,
    num_drivers: int,
    total_events: int,
    request_ratio: float,
    batch_size: int,
    rate: float,
    seed_only: bool,
    start_seq: int,
) -> RunStats:
    client: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(
        mongo_uri,
        serverSelectionTimeoutMS=5000,
        tz_aware=True,
    )
    db = client[database_name]
    start = time.perf_counter()
    requests_sent = 0
    searches_sent = 0

    try:
        classes, parts, drivers, ctx = factory.build_catalog(num_classes, num_parts, num_drivers)
        await _upsert_catalog_mongo(db, classes, parts, drivers)

        if not seed_only and total_events > 0:
            req_batch: list[dict[str, Any]] = []
            search_batch: list[dict[str, Any]] = []
            seq = start_seq

            for idx in range(total_events):
                seq += 1
                if factory.rng.random() < request_ratio:
                    req_batch.append(factory.generate_service_request(seq, ctx))
                    requests_sent += 1
                else:
                    search_batch.append(factory.generate_search_event(seq, ctx))
                    searches_sent += 1

                if len(req_batch) + len(search_batch) >= batch_size or idx == total_events - 1:
                    batch_count = len(req_batch) + len(search_batch)
                    batch_t0 = time.perf_counter()
                    await _insert_batch_idempotent(db["service_requests"], req_batch)
                    await _insert_batch_idempotent(db["search_events"], search_batch)
                    req_batch.clear()
                    search_batch.clear()

                    if rate > 0:
                        target_sec = batch_count / rate
                        sleep_sec = target_sec - (time.perf_counter() - batch_t0)
                        if sleep_sec > 0:
                            await asyncio.sleep(sleep_sec)
    finally:
        await client.close()

    elapsed = time.perf_counter() - start
    return RunStats(
        mode="mongo",
        classes_seeded=len(classes),
        parts_seeded=len(parts),
        drivers_seeded=len(drivers),
        requests_generated=requests_sent,
        search_events_generated=searches_sent,
        elapsed_sec=elapsed,
    )


def _to_api_request_payload(doc: dict[str, Any]) -> dict[str, Any]:
    return {
        "request_id": doc["request_id"],
        "customer_id": doc["customer_id"],
        "vehicle": doc["vehicle"],
        "issue_type": doc["issue_type"],
        "priority": doc["priority"],
        "driver_id": doc["driver_id"],
        "part_ids": doc["part_ids"],
        "location": doc["location"],
        "estimated_cost": doc["estimated_cost"],
    }


def _to_api_search_payload(doc: dict[str, Any]) -> dict[str, Any]:
    return {
        "event_id": doc["event_id"],
        "session_id": doc["session_id"],
        "query_text": doc["query_text"],
        "filters": doc["filters"],
        "part_id": doc["part_id"],
        "class_id": doc["class_id"],
        "result_count": doc["result_count"],
        "latency_ms": doc["latency_ms"],
    }


async def _post_idempotent(client: httpx.AsyncClient, url: str, payload: dict[str, Any]) -> None:
    resp = await client.post(url, json=payload)
    if resp.status_code not in (200, 201, 409):
        resp.raise_for_status()


async def run_api_mode(
    api_base_url: str,
    factory: DomainDataFactory,
    num_classes: int,
    num_parts: int,
    num_drivers: int,
    total_events: int,
    request_ratio: float,
    rate: float,
    concurrency: int,
    seed_only: bool,
    start_seq: int,
) -> RunStats:
    base = api_base_url.rstrip("/")
    start = time.perf_counter()
    requests_sent = 0
    searches_sent = 0

    classes, parts, drivers, ctx = factory.build_catalog(num_classes, num_parts, num_drivers)
    semaphore = asyncio.Semaphore(max(1, concurrency))

    async with httpx.AsyncClient(timeout=15.0) as client:

        async def _bounded_post(path: str, payload: dict[str, Any]) -> None:
            async with semaphore:
                await _post_idempotent(client, f"{base}{path}", payload)

        # Seed catalog via API (409 Conflict ignored for idempotency)
        await asyncio.gather(
            *[
                _bounded_post(
                    "/api/v1/classes",
                    {
                        "class_id": c["class_id"],
                        "name": c["name"],
                        "parent_class_id": c["parent_class_id"],
                        "description": c["description"],
                    },
                )
                for c in classes
            ]
        )
        await asyncio.gather(
            *[
                _bounded_post(
                    "/api/v1/parts",
                    {
                        "part_id": p["part_id"],
                        "sku": p["sku"],
                        "name": p["name"],
                        "brand": p["brand"],
                        "class_id": p["class_id"],
                        "unit_price": p["unit_price"],
                        "stock_qty": p["stock_qty"],
                        "attributes": p["attributes"],
                    },
                )
                for p in parts
            ]
        )
        await asyncio.gather(
            *[
                _bounded_post(
                    "/api/v1/drivers",
                    {
                        "driver_id": d["driver_id"],
                        "name": d["name"],
                        "phone": d["phone"],
                        "status": d["status"],
                        "rating": d["rating"],
                        "vehicle_type": d["vehicle_type"],
                        "service_regions": d["service_regions"],
                        "skills": d["skills"],
                        "current_location": d["current_location"],
                    },
                )
                for d in drivers
            ]
        )

        if not seed_only and total_events > 0:
            seq = start_seq
            interval = 1.0 / rate if rate > 0 else 0.0
            tasks: list[asyncio.Task[None]] = []
            for _ in range(total_events):
                seq += 1
                t0 = time.perf_counter()
                if factory.rng.random() < request_ratio:
                    payload = _to_api_request_payload(factory.generate_service_request(seq, ctx))
                    tasks.append(asyncio.create_task(_bounded_post("/api/v1/requests", payload)))
                    requests_sent += 1
                else:
                    payload = _to_api_search_payload(factory.generate_search_event(seq, ctx))
                    tasks.append(
                        asyncio.create_task(_bounded_post("/api/v1/search-events", payload))
                    )
                    searches_sent += 1

                if len(tasks) >= concurrency * 4:
                    await asyncio.gather(*tasks)
                    tasks.clear()

                if interval > 0:
                    sleep_sec = interval - (time.perf_counter() - t0)
                    if sleep_sec > 0:
                        await asyncio.sleep(sleep_sec)

            if tasks:
                await asyncio.gather(*tasks)

    elapsed = time.perf_counter() - start
    return RunStats(
        mode="api",
        classes_seeded=len(classes),
        parts_seeded=len(parts),
        drivers_seeded=len(drivers),
        requests_generated=requests_sent,
        search_events_generated=searches_sent,
        elapsed_sec=elapsed,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m services.generator",
        description="Generate 1M+ realistic roadside-assistance & car-part events.",
    )
    parser.add_argument("--mode", choices=["mongo", "api"], default="mongo")
    parser.add_argument("--count", type=int, default=10_000, help="Total events to generate")
    parser.add_argument(
        "--rate",
        type=float,
        default=0.0,
        help="Target events/second (0 = unthrottled maximum throughput)",
    )
    parser.add_argument(
        "--request-ratio",
        type=float,
        default=0.35,
        help="Fraction of events that are service_requests (remainder are search_events)",
    )
    parser.add_argument(
        "--batch-size", type=int, default=2_000, help="MongoDB bulk insert batch size"
    )
    parser.add_argument(
        "--concurrency", type=int, default=20, help="Concurrent HTTP requests in API mode"
    )
    parser.add_argument("--classes", type=int, default=12)
    parser.add_argument("--parts", type=int, default=250)
    parser.add_argument("--drivers", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--start-seq", type=int, default=0, help="Starting sequence offset for IDs")
    parser.add_argument(
        "--seed-only", action="store_true", help="Seed catalog only without generating events"
    )
    parser.add_argument(
        "--mongo-uri",
        default=os.getenv(
            "MONGO_HOST_URI",
            os.getenv(
                "MONGO_URI",
                "mongodb://roadside_app:change_me_app_password@localhost:27017,localhost:27018,localhost:27019/roadside_ops?replicaSet=rs0&authSource=roadside_ops",
            ),
        ),
    )
    parser.add_argument("--mongo-db", default=os.getenv("MONGO_DATABASE", "roadside_ops"))
    parser.add_argument("--api-url", default=os.getenv("API_BASE_URL", "http://localhost:8000"))
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    factory = DomainDataFactory(seed=args.seed)

    if args.mode == "mongo":
        stats = asyncio.run(
            run_mongo_mode(
                mongo_uri=args.mongo_uri,
                database_name=args.mongo_db,
                factory=factory,
                num_classes=args.classes,
                num_parts=args.parts,
                num_drivers=args.drivers,
                total_events=args.count,
                request_ratio=args.request_ratio,
                batch_size=args.batch_size,
                rate=args.rate,
                seed_only=args.seed_only,
                start_seq=args.start_seq,
            )
        )
    else:
        stats = asyncio.run(
            run_api_mode(
                api_base_url=args.api_url,
                factory=factory,
                num_classes=args.classes,
                num_parts=args.parts,
                num_drivers=args.drivers,
                total_events=args.count,
                request_ratio=args.request_ratio,
                rate=args.rate,
                concurrency=args.concurrency,
                seed_only=args.seed_only,
                start_seq=args.start_seq,
            )
        )

    print(
        f"[generator] mode={stats.mode} classes={stats.classes_seeded} parts={stats.parts_seeded} "
        f"drivers={stats.drivers_seeded} requests={stats.requests_generated} "
        f"search_events={stats.search_events_generated} total_events={stats.total_events} "
        f"elapsed={stats.elapsed_sec:.2f}s rate={stats.events_per_sec:.1f} events/s"
    )


if __name__ == "__main__":
    main()
