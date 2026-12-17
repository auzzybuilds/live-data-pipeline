"""Open-Meteo request building and response parsing."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable

import httpx

from .models import WeatherObservationMessage, city_slug


@dataclass(frozen=True)
class City:
    name: str
    country_code: str
    latitude: float
    longitude: float


CITIES: tuple[City, ...] = (
    City("New York", "US", 40.7128, -74.0060),
    City("London", "GB", 51.5074, -0.1278),
    City("Lagos", "NG", 6.5244, 3.3792),
    City("Tokyo", "JP", 35.6762, 139.6503),
    City("Sydney", "AU", -33.8688, 151.2093),
    City("Sao Paulo", "BR", -23.5505, -46.6333),
    City("Cape Town", "ZA", -33.9249, 18.4241),
    City("Reykjavik", "IS", 64.1466, -21.9426),
)

CURRENT_FIELDS = (
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "weather_code",
    "wind_speed_10m",
    "is_day",
)

# WMO weather interpretation codes used by Open-Meteo.
_CONDITIONS: tuple[tuple[tuple[int, ...], str], ...] = (
    ((0,), "Clear sky"),
    ((1,), "Mainly clear"),
    ((2,), "Partly cloudy"),
    ((3,), "Overcast"),
    ((45, 48), "Fog"),
    ((51, 53, 55, 56, 57), "Drizzle"),
    ((61, 63, 65, 66, 67), "Rain"),
    ((71, 73, 75, 77), "Snow"),
    ((80, 81, 82), "Rain showers"),
    ((85, 86), "Snow showers"),
    ((95, 96, 99), "Thunderstorm"),
)


def weather_code_to_condition(code: int) -> str:
    """Map a WMO weather code to a short human-readable label."""
    for codes, label in _CONDITIONS:
        if code in codes:
            return label
    return "Unknown"


def build_open_meteo_params(cities: Iterable[City]) -> dict[str, str]:
    city_list = list(cities)
    if not city_list:
        raise ValueError("at least one city is required")
    return {
        "latitude": ",".join(str(c.latitude) for c in city_list),
        "longitude": ",".join(str(c.longitude) for c in city_list),
        "current": ",".join(CURRENT_FIELDS),
        "timezone": "GMT",
        "wind_speed_unit": "kmh",
        "temperature_unit": "celsius",
        "precipitation_unit": "mm",
    }


def fetch_payload(client: httpx.Client, open_meteo_url: str, cities: Iterable[City]) -> Any:
    """Fetch the current-conditions document for all configured cities."""
    response = client.get(open_meteo_url, params=build_open_meteo_params(cities))
    response.raise_for_status()
    return response.json()


def _parse_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _as_utc(value: datetime | None) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def parse_open_meteo_payload(
    payload: Any,
    cities: Iterable[City],
    *,
    fetched_at: datetime | None = None,
    produced_at: datetime | None = None,
) -> list[WeatherObservationMessage]:
    """Turn a multi-location Open-Meteo response into queue messages.

    Open-Meteo returns a list when several coordinates are requested. A single
    location returns one object, so it is wrapped here for a uniform parser.
    """
    city_list = list(cities)
    if not city_list:
        raise ValueError("at least one city is required")

    if isinstance(payload, dict):
        if payload.get("error"):
            raise ValueError(f"Open-Meteo error: {payload.get('reason', 'unknown error')}")
        locations = [payload]
    elif isinstance(payload, list):
        locations = payload
    else:
        raise ValueError("unexpected Open-Meteo payload type")

    if len(locations) != len(city_list):
        raise ValueError(
            f"expected {len(city_list)} locations from Open-Meteo, got {len(locations)}"
        )

    fetch_time = _as_utc(fetched_at)
    produce_time = _as_utc(produced_at) if produced_at is not None else fetch_time
    messages: list[WeatherObservationMessage] = []

    for city, location in zip(city_list, locations, strict=True):
        if not isinstance(location, dict):
            raise ValueError(f"invalid location entry for {city.name}")
        if location.get("error"):
            raise ValueError(
                f"Open-Meteo error for {city.name}: {location.get('reason', 'unknown error')}"
            )
        current = location.get("current")
        if not isinstance(current, dict):
            raise ValueError(f"missing current block for {city.name}")

        missing = [
            field
            for field in (*CURRENT_FIELDS, "time")
            if current.get(field) is None
        ]
        if missing:
            raise ValueError(f"missing fields for {city.name}: {', '.join(missing)}")

        weather_code = int(current["weather_code"])
        messages.append(
            WeatherObservationMessage(
                event_id=f"{city_slug(city.name)}:{fetch_time.isoformat(timespec='microseconds')}",
                city=city.name,
                country_code=city.country_code,
                latitude=city.latitude,
                longitude=city.longitude,
                observed_at=_parse_utc(str(current["time"])),
                fetched_at=fetch_time,
                produced_at=produce_time,
                temperature_c=round(float(current["temperature_2m"]), 2),
                apparent_temperature_c=round(float(current["apparent_temperature"]), 2),
                relative_humidity_pct=int(round(float(current["relative_humidity_2m"]))),
                precipitation_mm=round(float(current["precipitation"]), 2),
                wind_speed_kmh=round(float(current["wind_speed_10m"]), 2),
                weather_code=weather_code,
                condition=weather_code_to_condition(weather_code),
                is_day=bool(int(current["is_day"])),
            )
        )

    return messages
