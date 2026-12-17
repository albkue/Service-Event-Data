from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

logger = logging.getLogger("sedp.airflow.daily_batch")


def _on_task_failure(context: dict) -> None:
    ti = context.get("task_instance")
    logger.error(
        "ALERT: DAG=%s task=%s execution_date=%s failed! Downstream warehouse load blocked.",
        getattr(ti, "dag_id", "unknown"),
        getattr(ti, "task_id", "unknown"),
        context.get("ds"),
    )


DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "on_failure_callback": _on_task_failure,
}

with DAG(
    dag_id="daily_lakehouse_warehouse",
    description="Daily idempotent Bronze -> Silver -> Gold -> Quality Gate -> Postgres -> dbt DAG",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["roadside", "batch", "warehouse", "quality"],
) as dag:
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=("python3 -m pipelines.batch.bronze_to_silver --run-date {{ ds }}"),
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=("python3 -m pipelines.batch.silver_to_gold --run-date {{ ds }}"),
    )

    # FR-10: Quality gate blocks warehouse load & dbt if any expectation fails (non-zero exit).
    quality_gate_gold = BashOperator(
        task_id="quality_gate_gold",
        bash_command=("python3 -m quality.run_checks --run-date {{ ds }} --layer gold"),
    )

    load_gold_to_postgres = BashOperator(
        task_id="load_gold_to_postgres",
        bash_command=("python3 -m pipelines.batch.load_postgres --run-date {{ ds }}"),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            "dbt run --project-dir /opt/platform/warehouse/dbt "
            "--profiles-dir /opt/platform/warehouse/dbt"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "dbt test --project-dir /opt/platform/warehouse/dbt "
            "--profiles-dir /opt/platform/warehouse/dbt"
        ),
    )

    (
        bronze_to_silver
        >> silver_to_gold
        >> quality_gate_gold
        >> load_gold_to_postgres
        >> dbt_run
        >> dbt_test
    )
