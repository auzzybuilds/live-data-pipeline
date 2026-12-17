from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from pipeline.weather import (
    CURRENT_FIELDS,
    CITIES,
    build_open_meteo_params,
    parse_open_meteo_payload,
    weather_code_to_condition,
)


def test_build_params_for_all_cities():
    params = build_open_meteo_params(CITIES)
    assert len(params["latitude"].split(",")) == len(CITIES) == 8
    assert len(params["longitude"].split(",")) == len(CITIES)
    assert params["current"].split(",") == list(CURRENT_FIELDS)
    assert params["timezone"] == "GMT"
    assert params["wind_speed_unit"] == "kmh"
    assert params["temperature_unit"] == "celsius"


def test_build_params_requires_a_city():
    with pytest.raises(ValueError):
        build_open_meteo_params([])


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        (0, "Clear sky"),
        (2, "Partly cloudy"),
        (45, "Fog"),
        (57, "Drizzle"),
        (63, "Rain"),
        (75, "Snow"),
        (81, "Rain showers"),
        (95, "Thunderstorm"),
        (123, "Unknown"),
    ],
)
def test_weather_code_mapping(code, expected):
    assert weather_code_to_condition(code) == expected


def test_parse_multi_location_payload(payload, two_cities, fetched_at):
    messages = parse_open_meteo_payload(
        payload,
        two_cities,
        fetched_at=fetched_at,
        produced_at=fetched_at + timedelta(seconds=1),
    )

    assert len(messages) == 2

    new_york, london = messages
    assert new_york.city == "New York"
    assert new_york.country_code == "US"
    assert new_york.event_id == "new-york:2026-12-17T10:46:00.000000+00:00"
    assert new_york.temperature_c == 0.3
    assert new_york.apparent_temperature_c == -4.1
    assert new_york.relative_humidity_pct == 76
    assert new_york.wind_speed_kmh == 12.6
    assert new_york.condition == "Clear sky"
    assert new_york.is_day is False
    assert new_york.observed_at == datetime(2026, 12, 17, 10, 45, tzinfo=timezone.utc)
    assert new_york.fetched_at == fetched_at
    assert new_york.produced_at == fetched_at + timedelta(seconds=1)
    assert new_york.source == "open-meteo"

    assert london.city == "London"
    assert london.country_code == "GB"
    assert london.temperature_c == 7.6
    assert london.condition == "Partly cloudy"
    assert london.is_day is True
    assert london.relative_humidity_pct == 88


def test_parse_single_location_object(payload, two_cities, fetched_at):
    one_city = two_cities[:1]
    messages = parse_open_meteo_payload([payload[0]], one_city, fetched_at=fetched_at)
    assert len(messages) == 1
    assert messages[0].city == one_city[0].name
    # produced_at falls back to fetched_at
    assert messages[0].produced_at == fetched_at


def test_parse_raises_on_api_error(fetched_at):
    with pytest.raises(ValueError, match="Open-Meteo error"):
        parse_open_meteo_payload(
            {"error": True, "reason": "latitude must be valid"},
            CITIES[:1],
            fetched_at=fetched_at,
        )


def test_parse_raises_on_wrong_location_count(payload, two_cities, fetched_at):
    with pytest.raises(ValueError, match="expected 3 locations"):
        parse_open_meteo_payload(payload, CITIES[:3], fetched_at=fetched_at)


def test_parse_raises_on_missing_current_field(payload, two_cities, fetched_at):
    payload[1]["current"].pop("wind_speed_10m")
    with pytest.raises(ValueError, match="missing fields for London: wind_speed_10m"):
        parse_open_meteo_payload(payload, two_cities, fetched_at=fetched_at)
