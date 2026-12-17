from __future__ import annotations

import json

import httpx

from pipeline.config import Settings
from pipeline.producer import run_cycle
from pipeline.weather import CITIES


class RecordingBroker:
    def __init__(self) -> None:
        self.published: list[tuple[str, str | None, str]] = []
        self.flushed = 0

    def publish(self, topic, key, payload):
        self.published.append((topic, key, payload))

    def flush(self):
        self.flushed += 1


class RecordingStore:
    def __init__(self) -> None:
        self.runs: list[dict] = []

    def record_ingest_run(self, **kwargs):
        self.runs.append(kwargs)


def _settings(**overrides) -> Settings:
    base = dict(
        broker_backend="sqlite",
        cities=CITIES[:2],
        open_meteo_url="https://weather.test/v1/forecast",
        kafka_topic="weather.observations",
    )
    base.update(overrides)
    return Settings(**base)


def test_run_cycle_publishes_each_city_and_records_success(payload):
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        return httpx.Response(200, json=payload)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    broker = RecordingBroker()
    store = RecordingStore()
    try:
        ok = run_cycle(_settings(), broker, store, client)
    finally:
        client.close()

    assert ok is True
    assert len(seen_urls) == 1
    assert "latitude=40.7128%2C51.5074" in seen_urls[0]

    messages = broker.published
    assert [key for _topic, key, _body in messages] == ["New York", "London"]
    assert all(topic == "weather.observations" for topic, _key, _body in messages)
    assert broker.flushed == 1

    bodies = [json.loads(body) for _topic, _key, body in messages]
    assert [body["city"] for body in bodies] == ["New York", "London"]
    assert [body["temperature_c"] for body in bodies] == [0.3, 7.6]
    assert all(body["event_id"].startswith(("new-york:", "london:")) for body in bodies)
    assert bodies[0]["fetched_at"] <= bodies[0]["produced_at"]

    assert len(store.runs) == 1
    run = store.runs[0]
    assert run["status"] == "ok"
    assert run["error"] is None
    assert run["broker"] == "sqlite"
    assert run["records_fetched"] == 2
    assert run["records_published"] == 2
    assert run["duration_ms"] >= 0
    assert run["started_at"] <= run["finished_at"]


def test_run_cycle_records_failure_on_upstream_error():
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json={"error": True, "reason": "upstream down"})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    broker = RecordingBroker()
    store = RecordingStore()
    try:
        ok = run_cycle(_settings(), broker, store, client)
    finally:
        client.close()

    assert ok is False
    assert broker.published == []
    assert len(store.runs) == 1
    run = store.runs[0]
    assert run["status"] == "failed"
    assert run["records_fetched"] == 0
    assert run["records_published"] == 0
    assert "HTTPStatusError" in run["error"]
    assert "503" in run["error"]


def test_run_cycle_records_failure_when_payload_is_invalid(payload):
    broken_payload = payload[:1]  # two cities configured, only one returned
    client = httpx.Client(
        transport=httpx.MockTransport(lambda _request: httpx.Response(200, json=broken_payload))
    )
    broker = RecordingBroker()
    store = RecordingStore()
    try:
        ok = run_cycle(_settings(), broker, store, client)
    finally:
        client.close()

    assert ok is False
    assert broker.published == []
    run = store.runs[0]
    assert run["status"] == "failed"
    assert "expected 2 locations" in run["error"]
