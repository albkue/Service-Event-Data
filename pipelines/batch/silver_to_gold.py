from __future__ import annotations

import argparse
import logging
import os
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import SparkSession

from pipelines.batch.bronze_to_silver import build_spark_session
from pipelines.batch.transforms import compute_daily_kpi_summary

logger = logging.getLogger("sedp.batch.gold")

SILVER_ENTITIES = ("drivers", "parts", "service_requests", "search_events")


def _read_silver(
    spark: SparkSession, base_uri: str, entity: str, run_date: str
) -> list[dict[str, Any]]:
    path = f"{base_uri.rstrip('/')}/silver/{entity}/run_date={run_date}"
    try:
        df = spark.read.parquet(path)
    except Exception:
        logger.warning("No silver partition found at %s", path)
        return []
    return [row.asDict(recursive=True) for row in df.collect()]


def run_silver_to_gold(spark: SparkSession, base_uri: str, run_date: str) -> dict[str, int]:
    loaded: dict[str, list[dict[str, Any]]] = {}
    counts: dict[str, int] = {}

    for entity in SILVER_ENTITIES:
        rows = _read_silver(spark, base_uri, entity, run_date)
        loaded[entity] = rows
        counts[entity] = len(rows)
        if not rows:
            continue
        out_path = f"{base_uri.rstrip('/')}/gold/{entity}"
        spark.createDataFrame(rows).write.mode("overwrite").partitionBy("run_date").parquet(
            out_path
        )
        logger.info("gold_entity=%s run_date=%s rows=%s", entity, run_date, len(rows))

    kpi = compute_daily_kpi_summary(
        run_date=run_date,
        requests=loaded.get("service_requests", []),
        search_events=loaded.get("search_events", []),
    )
    kpi_path = f"{base_uri.rstrip('/')}/gold/daily_kpi_summary"
    spark.createDataFrame([kpi]).write.mode("overwrite").partitionBy("kpi_date").parquet(kpi_path)
    counts["daily_kpi_summary"] = 1
    logger.info("gold_kpi=%s", kpi)
    return counts


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Spark Batch: Silver -> Gold curation & KPIs")
    parser.add_argument(
        "--run-date",
        default=datetime.now(UTC).strftime("%Y-%m-%d"),
        help="Partition date YYYY-MM-DD",
    )
    parser.add_argument(
        "--base-uri",
        default=f"s3a://{os.getenv('MINIO_BUCKET', 'lakehouse')}",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    spark = build_spark_session("sedp-silver-to-gold")
    try:
        counts = run_silver_to_gold(spark, args.base_uri, args.run_date)
        logger.info("Silver -> Gold complete for %s: %s", args.run_date, counts)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
