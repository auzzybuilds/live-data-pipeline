from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from pipeline.weather import CITIES, parse_open_meteo_payload

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "open_meteo_two_cities.json"


@pytest.fixture
def payload() -> list[dict]:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


@pytest.fixture
def two_cities():
    return CITIES[:2]


@pytest.fixture
def fetched_at() -> datetime:
    return datetime(2026, 12, 17, 10, 46, 0, tzinfo=timezone.utc)


@pytest.fixture
def sample_messages(payload, two_cities, fetched_at):
    return parse_open_meteo_payload(
        payload,
        two_cities,
        fetched_at=fetched_at,
        produced_at=fetched_at + timedelta(milliseconds=250),
    )
