from __future__ import annotations

import json
from pathlib import Path

import yaml


def test_docker_compose_has_all_six_profiles() -> None:
    compose = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    profiles = {p for svc in services.values() for p in svc.get("profiles", [])}
    assert {"core", "streaming", "batch", "warehouse", "orchestration", "monitoring"}.issubset(
        profiles
    )


def test_prometheus_and_grafana_configs_valid() -> None:
    prom = yaml.safe_load(Path("monitoring/prometheus/prometheus.yml").read_text(encoding="utf-8"))
    job_names = {j["job_name"] for j in prom["scrape_configs"]}
    assert {"fastapi", "mongodb"}.issubset(job_names)

    alerts = yaml.safe_load(Path("monitoring/prometheus/alerts.yml").read_text(encoding="utf-8"))
    alert_names = {r["alert"] for g in alerts["groups"] for r in g["rules"]}
    assert "FastApiHighErrorRate" in alert_names
    assert "MongoReplicaSetMemberDown" in alert_names
    assert "KafkaConsumerLagHigh" in alert_names

    dashboard = json.loads(
        Path("monitoring/grafana/dashboards/platform-overview.json").read_text(encoding="utf-8")
    )
    assert len(dashboard["panels"]) >= 4


def test_dba_scripts_and_ops_docs_exist() -> None:
    assert Path("infra/scripts/backup_mongo.sh").exists()
    assert Path("infra/scripts/restore_mongo.sh").exists()
    assert Path("infra/scripts/benchmark_mongo_indexes.py").exists()
    assert Path("docs/runbook.md").exists()
    assert Path("docs/benchmarks.md").exists()
