from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pytest

from pipeline.db import Store
from pipeline.weather import CITIES, parse_open_meteo_payload

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
if not TEST_DATABASE_URL:
    pytest.skip("TEST_DATABASE_URL is not set; skipping PostgreSQL integration tests", allow_module_level=True)

pytestmark = pytest.mark.integration


@pytest.fixture
def store():
    store = Store(TEST_DATABASE_URL)
    store.wait_until_ready(timeout_seconds=10)
    store.ensure_schema()
    with store.connect() as conn:
        conn.execute(
            "TRUNCATE weather_observations, ingest_runs, consumer_batches RESTART IDENTITY"
        )
    yield store
    with store.connect() as conn:
        conn.execute(
            "TRUNCATE weather_observations, ingest_runs, consumer_batches RESTART IDENTITY"
        )


def _messages(payload, fetched_at):
    return parse_open_meteo_payload(
        payload,
        CITIES[:2],
        fetched_at=fetched_at,
        produced_at=fetched_at,
    )


def test_ensure_schema_is_idempotent(store):
    store.ensure_schema()
    store.ensure_schema()
    assert store.ping() is True


def test_insert_dedupe_and_overview(store, payload):
    fetched_at = datetime.now(timezone.utc)
    messages = _messages(payload, fetched_at)
    first = store.insert_observations(messages)
    assert (first.inserted, first.duplicates) == (2, 0)

    duplicate = store.insert_observations(messages)
    assert (duplicate.inserted, duplicate.duplicates) == (0, 2)

    now = datetime.now(timezone.utc)
    store.record_ingest_run(
        started_at=now - timedelta(milliseconds=500),
        finished_at=now,
        broker="sqlite",
        records_fetched=2,
        records_published=2,
        duration_ms=500,
        status="ok",
    )
    store.record_ingest_run(
        started_at=now,
        finished_at=now + timedelta(milliseconds=100),
        broker="sqlite",
        records_fetched=0,
        records_published=0,
        duration_ms=100,
        status="failed",
        error="RuntimeError: upstream 503",
    )
    store.record_consumer_batch(
        broker="sqlite",
        messages_received=2,
        rows_inserted=2,
        duplicates_skipped=0,
        invalid_skipped=0,
        duration_ms=4,
    )

    overview = store.overview(minutes=15, limit=10)
    stats = overview["stats"]

    assert stats["observations_total"] == 2
    assert stats["cities_reporting"] == 2
    assert stats["observations_in_window"] == 2
    assert stats["consumer_batches_total"] == 1
    assert stats["messages_consumed_total"] == 2
    assert stats["rows_inserted_total"] == 2
    assert stats["duplicates_skipped_total"] == 0
    assert stats["invalid_skipped_total"] == 0
    assert stats["producer_runs_ok"] == 1
    assert stats["producer_runs_failed"] == 1
    assert stats["producer_records_published_total"] == 2
    assert stats["avg_batch_duration_ms"] == 4.0
    assert stats["producer_broker"] == "sqlite"
    assert stats["consumer_broker"] == "sqlite"
    assert stats["median_latency_ms"] is not None
    assert stats["p95_latency_ms"] >= stats["median_latency_ms"] > 0
    assert stats["latest_fetch_at"] == fetched_at
    assert stats["latest_ingest_at"] is not None

    # Latest conditions are sorted warmest first.
    assert [row["city"] for row in overview["latest"]] == ["London", "New York"]
    assert overview["latest"][0]["condition"] == "Partly cloudy"
    assert overview["latest"][0]["temperature_c"] == 7.6

    series = overview["series"]
    assert len(series["labels"]) == 1
    assert series["labels"][0] == fetched_at.isoformat()
    assert [ds["city"] for ds in series["datasets"]] == ["London", "New York"]
    assert series["datasets"][0]["data"] == [7.6]
    assert series["datasets"][1]["data"] == [0.3]

    assert len(overview["runs"]) == 2
    assert overview["runs"][0]["status"] == "failed"
    assert overview["runs"][1]["status"] == "ok"
    assert len(overview["consumer_batches"]) == 1


def test_latest_by_city_uses_newest_fetch(store, payload):
    fetched_at = datetime.now(timezone.utc)
    older = _messages(payload, fetched_at)
    stored = store.insert_observations(older)
    assert (stored.inserted, stored.duplicates) == (2, 0)

    newer_payload = [dict(location) for location in payload]
    newer_payload[0] = {
        **payload[0],
        "current": {**payload[0]["current"], "temperature_2m": 1.7, "weather_code": 3},
    }
    newer = _messages(newer_payload, fetched_at + timedelta(seconds=3))
    stored_newer = store.insert_observations(newer)
    assert (stored_newer.inserted, stored_newer.duplicates) == (2, 0)

    latest = store.latest_by_city()
    by_city = {row["city"]: row for row in latest}
    assert by_city["New York"]["temperature_c"] == 1.7
    assert by_city["New York"]["condition"] == "Overcast"
    assert [row["city"] for row in latest] == ["London", "New York"]

    series = store.temperature_series(minutes=15)
    assert len(series["labels"]) == 2
    new_york = next(ds for ds in series["datasets"] if ds["city"] == "New York")
    assert new_york["data"] == [0.3, 1.7]

    stats = store.stats(minutes=15)
    assert stats["observations_total"] == 4
    assert stats["cities_reporting"] == 2
    assert len(store.recent_runs(limit=5)) == 0


def test_time_window_excludes_old_observations(store, payload):
    old_time = datetime.now(timezone.utc) - timedelta(minutes=90)
    store.insert_observations(_messages(payload, old_time))
    store.insert_observations(_messages(payload, datetime.now(timezone.utc)))

    stats = store.stats(minutes=15)
    assert stats["observations_total"] == 4
    assert stats["observations_in_window"] == 2
    assert len(store.temperature_series(minutes=15)["labels"]) == 1
