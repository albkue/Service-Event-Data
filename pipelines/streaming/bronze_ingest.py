from __future__ import annotations

import argparse
import logging
import os
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from pipelines.streaming.schemas import parse_and_validate_cdc_record

logger = logging.getLogger("sedp.streaming.bronze")

BRONZE_SPARK_SCHEMA = StructType(
    [
        StructField("collection", StringType(), False),
        StructField("op", StringType(), False),
        StructField("business_key", StringType(), False),
        StructField("event_ts", StringType(), False),
        StructField("ingested_at", StringType(), False),
        StructField("dt", StringType(), False),
        StructField("kafka_topic", StringType(), False),
        StructField("kafka_partition", LongType(), False),
        StructField("kafka_offset", LongType(), False),
        StructField("after_json", StringType(), True),
        StructField("before_json", StringType(), True),
    ]
)


def build_spark_session(app_name: str = "sedp-bronze-streaming") -> SparkSession:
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
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .getOrCreate()
    )


def process_microbatch(
    batch_df: DataFrame,
    batch_id: int,
    spark: SparkSession,
    bronze_base_path: str,
    kafka_bootstrap: str,
) -> None:
    if batch_df.isEmpty():
        return

    rows = batch_df.selectExpr(
        "CAST(value AS STRING) AS raw_value",
        "topic",
        "partition",
        "offset",
        "CAST(timestamp AS LONG) * 1000 AS kafka_ts_ms",
    ).collect()

    now = datetime.now(UTC)
    valid_by_collection: dict[str, list[dict[str, object]]] = {}
    dlq_rows: list[tuple[str, str, str]] = []

    for row in rows:
        bronze, dlq = parse_and_validate_cdc_record(
            raw_value=row["raw_value"],
            topic=row["topic"],
            partition=int(row["partition"]),
            offset=int(row["offset"]),
            kafka_ts_ms=int(row["kafka_ts_ms"]) if row["kafka_ts_ms"] is not None else None,
            now=now,
        )
        if bronze is not None:
            valid_by_collection.setdefault(bronze.collection, []).append(bronze.to_dict())
        elif dlq is not None:
            dlq_key = f"{dlq.source_topic}:{dlq.kafka_partition}:{dlq.kafka_offset}"
            dlq_rows.append((dlq.dlq_topic, dlq_key, dlq.to_json()))

    # 1. Land valid CDC envelopes into immutable Parquet Bronze partitions
    for collection, records in valid_by_collection.items():
        out_df = spark.createDataFrame(records, schema=BRONZE_SPARK_SCHEMA)
        target_path = f"{bronze_base_path.rstrip('/')}/{collection}"
        out_df.write.mode("append").partitionBy("dt").parquet(target_path)
        logger.info(
            "batch_id=%s collection=%s valid_rows=%s target=%s",
            batch_id,
            collection,
            len(records),
            target_path,
        )

    # 2. Route malformed / contract-violating records to Dead-Letter Kafka topics (FR-11)
    if dlq_rows:
        dlq_df = spark.createDataFrame(dlq_rows, schema=["topic", "key", "value"])
        (
            dlq_df.selectExpr(
                "CAST(topic AS STRING) AS topic",
                "CAST(key AS STRING) AS key",
                "CAST(value AS STRING) AS value",
            )
            .write.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap)
            .save()
        )
        logger.warning("batch_id=%s routed %s invalid records to DLQ", batch_id, len(dlq_rows))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Spark Structured Streaming Kafka -> MinIO Bronze")
    parser.add_argument(
        "--kafka-bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    )
    parser.add_argument(
        "--topic-pattern",
        default=os.getenv("CDC_TOPIC_PATTERN", r"ops\.roadside_ops\..*"),
    )
    parser.add_argument(
        "--bucket",
        default=os.getenv("MINIO_BUCKET", "lakehouse"),
    )
    parser.add_argument(
        "--trigger-interval",
        default=os.getenv("STREAM_TRIGGER_INTERVAL", "10 seconds"),
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process all available offsets and exit (useful for backfills & smoke tests)",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    spark = build_spark_session()
    bronze_base_path = f"s3a://{args.bucket}/bronze"
    checkpoint_path = f"s3a://{args.bucket}/checkpoints/bronze_ingest"

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribePattern", args.topic_pattern)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    writer = raw_stream.writeStream.foreachBatch(
        lambda df, bid: process_microbatch(df, bid, spark, bronze_base_path, args.kafka_bootstrap)
    ).option("checkpointLocation", checkpoint_path)

    if args.once:
        query = writer.trigger(availableNow=True).start()
    else:
        query = writer.trigger(processingTime=args.trigger_interval).start()

    query.awaitTermination()


if __name__ == "__main__":
    main()
