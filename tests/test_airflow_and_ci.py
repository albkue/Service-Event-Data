from __future__ import annotations

import ast
from pathlib import Path

import yaml


def test_airflow_dags_are_valid_python_and_enforce_quality_gate() -> None:
    dag_file = Path("airflow/dags/daily_lakehouse_warehouse_dag.py")
    source = dag_file.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert tree is not None

    # Verify backfill templating and retry config
    assert "{{ ds }}" in source
    assert '"retries": 2' in source

    # Verify quality gate is strictly wired between silver_to_gold and load_gold_to_postgres
    chain_idx_silver = source.index("silver_to_gold")
    chain_idx_gate = source.rindex("quality_gate_gold")
    chain_idx_load = source.rindex("load_gold_to_postgres")
    chain_idx_dbt = source.rindex("dbt_run")
    assert chain_idx_silver < chain_idx_gate < chain_idx_load < chain_idx_dbt

    backup_dag = Path("airflow/dags/mongo_backup_dag.py").read_text(encoding="utf-8")
    assert ast.parse(backup_dag) is not None
    assert "backup_mongo.sh" in backup_dag


def test_github_actions_ci_workflow_valid() -> None:
    ci_path = Path(".github/workflows/ci.yml")
    cfg = yaml.safe_load(ci_path.read_text(encoding="utf-8"))
    assert cfg["name"] == "CI"
    steps = cfg["jobs"]["lint-and-test"]["steps"]
    commands = "\n".join(s.get("run", "") for s in steps)
    assert "ruff check" in commands
    assert "pytest" in commands
    assert "docker compose" in commands
