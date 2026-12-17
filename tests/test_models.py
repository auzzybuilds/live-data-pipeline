from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from pipeline.models import WeatherObservationMessage, city_slug


def test_city_slug():
    assert city_slug("New York") == "new-york"
    assert city_slug("  Sao   Paulo ") == "sao-paulo"


def test_message_round_trip(sample_messages):
    original = sample_messages[0]
    restored = WeatherObservationMessage.from_json(original.to_json())
    assert restored == original
    assert restored.city == "New York"


def test_message_rejects_naive_timestamp(sample_messages):
    data = sample_messages[0].to_record()
    data["fetched_at"] = datetime(2026, 12, 17, 10, 46)
    with pytest.raises(ValidationError, match="timezone"):
        WeatherObservationMessage(**data)


def test_message_rejects_out_of_range_humidity(sample_messages):
    data = sample_messages[0].to_record()
    data["relative_humidity_pct"] = 140
    with pytest.raises(ValidationError):
        WeatherObservationMessage(**data)


def test_message_rejects_extra_fields(sample_messages):
    data = sample_messages[0].to_record()
    data["unexpected"] = "value"
    with pytest.raises(ValidationError):
        WeatherObservationMessage(**data)


def test_message_rejects_unknown_source(sample_messages):
    data = sample_messages[0].to_record()
    data["source"] = "other-api"
    with pytest.raises(ValidationError):
        WeatherObservationMessage(**data)


def test_message_rejects_bad_json():
    with pytest.raises(ValidationError):
        WeatherObservationMessage.from_json('{"city": "London"}')


def test_timestamps_are_normalized_to_utc(sample_messages):
    data = sample_messages[0].to_record()
    plus_two = timezone(timedelta(hours=2))
    data["observed_at"] = datetime(2026, 12, 17, 12, 45, tzinfo=plus_two)
    message = WeatherObservationMessage(**data)
    assert message.observed_at == datetime(2026, 12, 17, 10, 45, tzinfo=timezone.utc)
    assert message.observed_at.utcoffset() == timedelta(0)
