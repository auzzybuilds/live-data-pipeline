from __future__ import annotations

import psycopg
from fastapi.testclient import TestClient

from pipeline.config import Settings
from pipeline.dashboard import create_app


class FakeStore:
    def __init__(self) -> None:
        self.calls: list[tuple[int, int]] = []
        self.healthy = True
        self.fail = False

    def ping(self) -> bool:
        return self.healthy

    def overview(self, minutes: int = 15, limit: int = 12) -> dict:
        self.calls.append((minutes, limit))
        if self.fail:
            raise psycopg.OperationalError("database offline")
        return {
            "window_minutes": minutes,
            "stats": {
                "observations_total": 42,
                "cities_reporting": 8,
                "observations_in_window": 16,
                "median_latency_ms": 12.5,
                "p95_latency_ms": 21.0,
                "producer_runs_ok": 5,
                "producer_runs_failed": 0,
                "producer_records_published_total": 40,
                "consumer_batches_total": 5,
                "messages_consumed_total": 40,
                "duplicates_skipped_total": 0,
                "invalid_skipped_total": 0,
                "avg_batch_duration_ms": 3.2,
                "latest_ingest_at": "2026-12-17T10:50:00+00:00",
                "last_batch_at": "2026-12-17T10:50:00+00:00",
                "producer_broker": "sqlite",
                "consumer_broker": "sqlite",
            },
            "series": {"labels": [], "datasets": []},
            "latest": [],
            "runs": [],
            "consumer_batches": [],
        }


def _client(store: FakeStore) -> TestClient:
    app = create_app(
        settings=Settings(dashboard_port=8000, broker_backend="sqlite"), store=store
    )
    return TestClient(app)


def test_index_and_static_assets_are_served():
    with _client(FakeStore()) as client:
        index = client.get("/")
        assert index.status_code == 200
        assert "Skyline" in index.text
        assert "/static/app.js" in index.text
        assert "cdn.jsdelivr.net/npm/chart.js@4.4.7" in index.text

        script = client.get("/static/app.js")
        assert script.status_code == 200
        assert "temperature-chart" in script.text

        styles = client.get("/static/styles.css")
        assert styles.status_code == 200
        assert ".dashboard-grid" in styles.text


def test_overview_endpoint_passes_params_and_disables_cache():
    store = FakeStore()
    with _client(store) as client:
        response = client.get("/api/overview?minutes=30&limit=5")
        assert response.status_code == 200
        assert response.headers["cache-control"] == "no-store"
        body = response.json()
        assert body["window_minutes"] == 30
        assert body["stats"]["observations_total"] == 42
        assert store.calls == [(30, 5)]


def test_overview_endpoint_validates_query_params():
    with _client(FakeStore()) as client:
        assert client.get("/api/overview?minutes=0").status_code == 422
        assert client.get("/api/overview?minutes=999").status_code == 422
        assert client.get("/api/overview?limit=0").status_code == 422


def test_health_endpoint_reports_ok_and_degraded():
    store = FakeStore()
    with _client(store) as client:
        ok = client.get("/api/health")
        assert ok.status_code == 200
        assert ok.json() == {"status": "ok", "database": True, "queue_backend": "sqlite"}

        store.healthy = False
        degraded = client.get("/api/health")
        assert degraded.status_code == 503
        assert degraded.json()["detail"] == "PostgreSQL is unavailable"


def test_overview_returns_503_when_database_fails():
    store = FakeStore()
    store.fail = True
    with _client(store) as client:
        response = client.get("/api/overview")
        assert response.status_code == 503
        assert response.json()["detail"] == "PostgreSQL query failed"
