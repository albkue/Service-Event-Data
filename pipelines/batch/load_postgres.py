from __future__ import annotations

import argparse
import logging
import os
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = logging.getLogger("sedp.batch.postgres_loader")

TABLE_SPECS: dict[str, tuple[str, list[str], str]] = {
    "drivers": (
        "raw_gold.stg_drivers",
        [
            "driver_id",
            "name",
            "phone",
            "status",
            "rating",
            "vehicle_type",
            "city",
            "region",
            "longitude",
            "latitude",
            "created_at",
            "updated_at",
            "run_date",
        ],
        "driver_id",
    ),
    "parts": (
        "raw_gold.stg_parts",
        [
            "part_id",
            "sku",
            "name",
            "brand",
            "class_id",
            "class_name",
            "unit_price",
            "stock_qty",
            "warranty_months",
            "created_at",
            "updated_at",
            "run_date",
        ],
        "part_id",
    ),
    "service_requests": (
        "raw_gold.stg_service_requests",
        [
            "request_id",
            "customer_id",
            "vehicle_make",
            "vehicle_model",
            "vehicle_year",
            "issue_type",
            "status",
            "priority",
            "driver_id",
            "part_count",
            "primary_part_id",
            "city",
            "region",
            "longitude",
            "latitude",
            "response_time_sec",
            "estimated_cost",
            "created_at",
            "updated_at",
            "run_date",
        ],
        "request_id",
    ),
    "search_events": (
        "raw_gold.stg_search_events",
        [
            "event_id",
            "session_id",
            "query_text",
            "brand_filter",
            "part_id",
            "class_id",
            "result_count",
            "latency_ms",
            "created_at",
            "run_date",
        ],
        "event_id",
    ),
    "daily_kpi_summary": (
        "raw_gold.daily_kpi_summary",
        [
            "kpi_date",
            "total_requests",
            "completed_requests",
            "avg_response_time_sec",
            "total_searches",
            "part_click_rate",
            "updated_at",
        ],
        "kpi_date",
    ),
}


def build_upsert_sql(table: str, columns: list[str], conflict_key: str) -> str:
    col_list = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))
    update_cols = [c for c in columns if c != conflict_key]
    update_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
    return (
        f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) "
        f"ON CONFLICT ({conflict_key}) DO UPDATE SET {update_clause}"
    )


def upsert_rows_postgres(
    pg_dsn: str,
    entity: str,
    rows: list[dict[str, Any]],
) -> int:
    if not rows:
        return 0
    import psycopg

    table, columns, conflict_key = TABLE_SPECS[entity]
    sql = build_upsert_sql(table, columns, conflict_key)
    values = [tuple(row.get(col) for col in columns) for row in rows]
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, values)
        conn.commit()
    return len(values)


def load_gold_to_postgres(
    spark: SparkSession,
    base_uri: str,
    run_date: str,
    pg_dsn: str,
) -> dict[str, int]:
    loaded_counts: dict[str, int] = {}
    for entity in TABLE_SPECS:
        part_col = "kpi_date" if entity == "daily_kpi_summary" else "run_date"
        path = f"{base_uri.rstrip('/')}/gold/{entity}/{part_col}={run_date}"
        try:
            df = spark.read.parquet(path)
            rows = [row.asDict(recursive=True) for row in df.collect()]
            for row in rows:
                row.setdefault(part_col, run_date)
        except Exception:
            logger.warning("No gold partition at %s; skipping.", path)
            rows = []

        count = upsert_rows_postgres(pg_dsn, entity, rows)
        loaded_counts[entity] = count
        logger.info("Upserted entity=%s run_date=%s rows=%s", entity, run_date, count)
    return loaded_counts


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Idempotent Gold Parquet -> PostgreSQL loader")
    parser.add_argument("--run-date", default=datetime.now(UTC).strftime("%Y-%m-%d"))
    parser.add_argument("--base-uri", default=f"s3a://{os.getenv('MINIO_BUCKET', 'lakehouse')}")
    parser.add_argument(
        "--pg-dsn",
        default=os.getenv(
            "POSTGRES_DSN",
            "postgresql://warehouse:change_me_postgres_password@postgres:5432/roadside_dw",
        ),
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    from pipelines.batch.bronze_to_silver import build_spark_session

    spark = build_spark_session("sedp-load-postgres")
    try:
        counts = load_gold_to_postgres(spark, args.base_uri, args.run_date, args.pg_dsn)
        logger.info("Gold -> Postgres load complete for %s: %s", args.run_date, counts)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
