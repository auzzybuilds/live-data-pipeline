"""Queue message contract and lightweight validation helpers."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


def city_slug(name: str) -> str:
    """Return a stable, URL-safe identifier for a city name."""
    slug = re.sub(r"[^a-z0-9]+", "-", name.strip().lower()).strip("-")
    return slug or "unknown"


class WeatherObservationMessage(BaseModel):
    """One city-level weather snapshot fetched from Open-Meteo.

    ``observed_at`` is the source timestamp from Open-Meteo (15-minute buckets).
    ``fetched_at`` is when this pipeline polled the API. Rows are unique on
    ``(city, fetched_at)`` so retries are idempotent while every poll still
    produces a new live data point.
    """

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1, max_length=200)
    city: str = Field(min_length=1, max_length=100)
    country_code: str = Field(min_length=2, max_length=2)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    observed_at: datetime
    fetched_at: datetime
    produced_at: datetime
    temperature_c: float = Field(ge=-100, le=70)
    apparent_temperature_c: float = Field(ge=-120, le=80)
    relative_humidity_pct: int = Field(ge=0, le=100)
    precipitation_mm: float = Field(ge=0, le=1000)
    wind_speed_kmh: float = Field(ge=0, le=500)
    weather_code: int = Field(ge=0, le=99)
    condition: str = Field(min_length=1, max_length=80)
    is_day: bool
    source: Literal["open-meteo"] = "open-meteo"

    @field_validator("observed_at", "fetched_at", "produced_at")
    @classmethod
    def require_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a timezone")
        return value.astimezone(timezone.utc)

    @classmethod
    def from_json(cls, payload: str) -> "WeatherObservationMessage":
        return cls.model_validate_json(payload)

    def to_json(self) -> str:
        return self.model_dump_json()

    def to_record(self) -> dict:
        return self.model_dump()
