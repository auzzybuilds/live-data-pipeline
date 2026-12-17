from __future__ import annotations

import pytest

from pipeline.brokers import SQLiteBroker, create_broker
from pipeline.config import Settings


def test_publish_consume_ack_round_trip(tmp_path):
    broker = SQLiteBroker(tmp_path / "queue.db")
    try:
        broker.publish("weather", "London", '{"n": 1}')
        broker.publish("weather", "Tokyo", '{"n": 2}')

        first_read = broker.consume("weather", "group", max_messages=10, block_ms=0)
        assert [(m.key, m.payload) for m in first_read] == [
            ("London", '{"n": 1}'),
            ("Tokyo", '{"n": 2}'),
        ]

        # Unacknowledged messages are delivered again (at-least-once).
        second_read = broker.consume("weather", "group", max_messages=10, block_ms=0)
        assert [m.id for m in second_read] == [m.id for m in first_read]

        broker.ack(first_read[:1])
        remaining = broker.consume("weather", "group", max_messages=10, block_ms=0)
        assert [m.key for m in remaining] == ["Tokyo"]

        broker.ack(remaining)
        assert broker.consume("weather", "group", max_messages=10, block_ms=0) == []
    finally:
        broker.close()


def test_topics_are_isolated_and_batch_limit_is_respected(tmp_path):
    broker = SQLiteBroker(tmp_path / "queue.db")
    try:
        for index in range(5):
            broker.publish("a", None, str(index))
        broker.publish("b", "other", "ignored")

        batch = broker.consume("a", "group", max_messages=3, block_ms=0)
        assert [m.payload for m in batch] == ["0", "1", "2"]
        assert broker.consume("missing", "group", max_messages=3, block_ms=0) == []
    finally:
        broker.close()


def test_ack_with_empty_list_is_a_noop(tmp_path):
    broker = SQLiteBroker(tmp_path / "queue.db")
    try:
        broker.ack([])
        assert broker.consume("weather", "group", max_messages=1, block_ms=0) == []
    finally:
        broker.close()


def test_create_broker_selects_sqlite(tmp_path):
    settings = Settings(
        broker_backend="sqlite", sqlite_queue_path=str(tmp_path / "queue.db")
    )
    broker = create_broker(settings)
    try:
        assert isinstance(broker, SQLiteBroker)
    finally:
        broker.close()


def test_create_broker_rejects_unknown_backend():
    with pytest.raises(ValueError, match="unknown BROKER_BACKEND"):
        create_broker(Settings(broker_backend="rabbitmq"))
