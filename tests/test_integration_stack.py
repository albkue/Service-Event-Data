from __future__ import annotations

import os

import httpx
import pytest


@pytest.mark.integration
def test_live_api_health_and_ready() -> None:
    base_url = os.getenv("API_BASE_URL", "http://localhost:8000").rstrip("/")
    health = httpx.get(f"{base_url}/health", timeout=5.0)
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    ready = httpx.get(f"{base_url}/ready", timeout=5.0)
    assert ready.status_code == 200
    body = ready.json()
    assert body["status"] == "ready"
    assert body["mongo"]["ok"] is True
    assert body["mongo"]["replica_set"] == os.getenv("MONGO_REPLICA_SET", "rs0")
