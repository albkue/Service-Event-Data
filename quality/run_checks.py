from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import UTC, datetime
from typing import Any

from quality.expectations import ValidationReport
from quality.suites import SUITES_BY_ENTITY

logger = logging.getLogger("sedp.quality.gate")


def _read_parquet_rows(
    base_uri: str, layer: str, entity: str, run_date: str
) -> list[dict[str, Any]]:
    from pipelines.batch.bronze_to_silver import build_spark_session

    spark = build_spark_session("sedp-quality-gate")
    path = f"{base_uri.rstrip('/')}/{layer}/{entity}/run_date={run_date}"
    try:
        df = spark.read.parquet(path)
        return [row.asDict(recursive=True) for row in df.collect()]
    except Exception:
        logger.warning("Partition %s not found; validating empty dataset.", path)
        return []
    finally:
        spark.stop()


def validate_datasets(
    datasets: dict[str, list[dict[str, Any]]],
) -> tuple[bool, list[ValidationReport]]:
    reports: list[ValidationReport] = []
    all_ok = True
    for entity, suite_factory in SUITES_BY_ENTITY.items():
        rows = datasets.get(entity, [])
        report = suite_factory().validate(rows)
        reports.append(report)
        if not report.success:
            all_ok = False
    return all_ok, reports


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run data quality gates before warehouse load.")
    parser.add_argument("--run-date", default=datetime.now(UTC).strftime("%Y-%m-%d"))
    parser.add_argument("--layer", choices=["silver", "gold"], default="gold")
    parser.add_argument("--base-uri", default=f"s3a://{os.getenv('MINIO_BUCKET', 'lakehouse')}")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    datasets = {
        entity: _read_parquet_rows(args.base_uri, args.layer, entity, args.run_date)
        for entity in SUITES_BY_ENTITY
    }
    passed, reports = validate_datasets(datasets)
    summary = {
        "run_date": args.run_date,
        "layer": args.layer,
        "overall_success": passed,
        "suites": [r.to_dict() for r in reports],
    }
    print(json.dumps(summary, indent=2))

    if not passed:
        logger.error(
            "Data quality gate FAILED for %s (%s). Blocking downstream tasks.",
            args.run_date,
            args.layer,
        )
        sys.exit(1)

    logger.info("All data quality checks PASSED for %s (%s).", args.run_date, args.layer)


if __name__ == "__main__":
    main()
