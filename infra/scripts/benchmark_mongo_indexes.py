from __future__ import annotations

import argparse
import asyncio
import os
import time
from typing import Any

from pymongo import AsyncMongoClient

BENCHMARK_QUERIES: list[tuple[str, str, dict[str, Any], list[tuple[str, int]]]] = [
    (
        "requests_by_status_recent",
        "service_requests",
        {"status": "completed"},
        [("created_at", -1)],
    ),
    (
        "requests_by_driver_recent",
        "service_requests",
        {"driver_id": "drv_00001"},
        [("created_at", -1)],
    ),
    (
        "search_events_by_part_recent",
        "search_events",
        {"part_id": "prt_000001"},
        [("created_at", -1)],
    ),
    (
        "parts_by_class_and_brand",
        "parts",
        {"class_id": "cls_battery", "brand": "Bosch"},
        [],
    ),
]


async def explain_query(
    db: Any,
    collection: str,
    query: dict[str, Any],
    sort_spec: list[tuple[str, int]],
    hint_collscan: bool = False,
) -> dict[str, Any]:
    cmd: dict[str, Any] = {
        "find": collection,
        "filter": query,
        "limit": 50,
    }
    if sort_spec:
        cmd["sort"] = dict(sort_spec)
    if hint_collscan:
        cmd["hint"] = {"$natural": 1}

    t0 = time.perf_counter()
    explain = await db.command({"explain": cmd, "verbosity": "executionStats"})
    wall_ms = (time.perf_counter() - t0) * 1000.0
    stats = explain["executionStats"]
    plan = explain["queryPlanner"]["winningPlan"]
    return {
        "execution_time_ms": stats.get("executionTimeMillis"),
        "wall_ms": round(wall_ms, 2),
        "docs_examined": stats.get("totalDocsExamined"),
        "keys_examined": stats.get("totalKeysExamined"),
        "returned": stats.get("nReturned"),
        "stage": plan.get("stage"),
    }


async def run_benchmarks(mongo_uri: str, db_name: str) -> None:
    client: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(
        mongo_uri, serverSelectionTimeoutMS=5000
    )
    db = client[db_name]
    try:
        print("| Query | Mode | Stage | Docs Examined | Keys Examined | Exec Time (ms) |")
        print("|---|---|---|---:|---:|---:|")
        for label, col, query, sort_spec in BENCHMARK_QUERIES:
            before = await explain_query(db, col, query, sort_spec, hint_collscan=True)
            after = await explain_query(db, col, query, sort_spec, hint_collscan=False)
            print(
                f"| {label} | Before (COLLSCAN) | {before['stage']} | "
                f"{before['docs_examined']} | {before['keys_examined']} | "
                f"{before['execution_time_ms']} |"
            )
            print(
                f"| {label} | After (Indexed) | {after['stage']} | "
                f"{after['docs_examined']} | {after['keys_examined']} | "
                f"{after['execution_time_ms']} |"
            )
    finally:
        await client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark MongoDB queries before/after indexes.")
    parser.add_argument(
        "--mongo-uri",
        default=os.getenv(
            "MONGO_HOST_URI",
            "mongodb://roadside_app:change_me_app_password@localhost:27017,localhost:27018,localhost:27019/roadside_ops?replicaSet=rs0&authSource=roadside_ops",
        ),
    )
    parser.add_argument("--db", default=os.getenv("MONGO_DATABASE", "roadside_ops"))
    args = parser.parse_args()
    asyncio.run(run_benchmarks(args.mongo_uri, args.db))


if __name__ == "__main__":
    main()
