from __future__ import annotations

import argparse
import logging
import os
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import SparkSession

from pipelines.batch.transforms import (
    deduplicate_bronze_events,
    normalize_driver,
    normalize_part,
    normalize_part_class,
    normalize_search_event,
    normalize_service_request,
)

logger = logging.getLogger("sedp.batch.silver")

COLLECTIONS = ("classes", "parts", "drivers", "service_requests", "search_events")


def build_spark_session(app_name: str = "sedp-bronze-to-silver") -> SparkSession:
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_user = os.getenv("MINIO_ROOT_USER", "minioadmin")
    minio_pass = os.getenv("MINIO_ROOT_PASSWORD", "change_me_minio_password")
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_pass)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .getOrCreate()
    )


def _read_bronze_partition(
    spark: SparkSession,
    base_uri: str,
    collection: str,
    run_date: str,
) -> list[dict[str, Any]]:
    path = f"{base_uri.rstrip('/')}/bronze/{collection}/dt={run_date}"
    try:
        df = spark.read.parquet(path)
    except Exception:
        logger.warning("No bronze partition found at %s; skipping.", path)
        return []
    return [row.asDict(recursive=True) for row in df.collect()]


def run_bronze_to_silver(spark: SparkSession, base_uri: str, run_date: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    class_lookup: dict[str, str] = {}

    normalizers = {
        "classes": lambda s: normalize_part_class(s, run_date),
        "parts": lambda s: normalize_part(s, run_date, class_lookup=class_lookup),
        "drivers": lambda s: normalize_driver(s, run_date),
        "service_requests": lambda s: normalize_service_request(s, run_date),
        "search_events": lambda s: normalize_search_event(s, run_date),
    }

    for collection in COLLECTIONS:
        raw_rows = _read_bronze_partition(spark, base_uri, collection, run_date)
        deduped = deduplicate_bronze_events(raw_rows)
        normalized = [normalizers[collection](row["after_json"]) for row in deduped]

        if collection == "classes":
            class_lookup = {c["class_id"]: c["name"] for c in normalized}

        counts[collection] = len(normalized)
        if not normalized:
            logger.info("collection=%s run_date=%s silver_rows=0", collection, run_date)
            continue

        out_df = spark.createDataFrame(normalized)
        out_path = f"{base_uri.rstrip('/')}/silver/{collection}"
        out_df.write.mode("overwrite").partitionBy("run_date").parquet(out_path)
        logger.info(
            "collection=%s run_date=%s silver_rows=%s target=%s",
            collection,
            run_date,
            len(normalized),
            out_path,
        )

    return counts


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Spark Batch: Bronze -> Silver deduplication")
    parser.add_argument(
        "--run-date",
        default=datetime.now(UTC).strftime("%Y-%m-%d"),
        help="Partition date YYYY-MM-DD (idempotent backfill target)",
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
    spark = build_spark_session()
    try:
        counts = run_bronze_to_silver(spark, args.base_uri, args.run_date)
        logger.info("Bronze -> Silver complete for %s: %s", args.run_date, counts)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
