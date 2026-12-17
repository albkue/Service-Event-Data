from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "dba-ops",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="daily_mongo_backup",
    description="Scheduled daily mongodump --oplog backup for roadside_ops replica set (FR-13)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["dba", "mongodb", "backup"],
) as dag:
    run_mongodump = BashOperator(
        task_id="run_mongodump",
        bash_command="bash /opt/platform/infra/scripts/backup_mongo.sh {{ ds_nodash }}",
    )

    verify_backup_archive = BashOperator(
        task_id="verify_backup_archive",
        bash_command=(
            "test -s /opt/platform/backups/roadside_ops_{{ ds_nodash }}.archive.gz "
            "&& echo 'Backup archive verified for {{ ds_nodash }}'"
        ),
    )

    run_mongodump >> verify_backup_archive
