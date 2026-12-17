from __future__ import annotations

import os
import uuid

import pytest

from pipeline.brokers import RedisBroker, create_broker
from pipeline.config import Settings

TEST_REDIS_URL = os.getenv("TEST_REDIS_URL")
if not TEST_REDIS_URL:
    pytest.skip("TEST_REDIS_URL is not set; skipping Redis broker tests", allow_module_level=True)


def test_redis_broker_publish_recovers_pending_and_acks():
    broker = RedisBroker(TEST_REDIS_URL)
    stream = f"test:weather:{uuid.uuid4().hex}"
    group = "weather-loader"
    try:
        broker.publish(stream, "London", '{"n": 1}')
        broker.publish(stream, "Tokyo", '{"n": 2}')

        first_read = broker.consume(stream, group, max_messages=10, block_ms=0)
        assert [(m.key, m.payload) for m in first_read] == [
            ("London", '{"n": 1}'),
            ("Tokyo", '{"n": 2}'),
        ]

        # Without an ACK, the same consumer gets its pending entries again.
        recovered = broker.consume(stream, group, max_messages=10, block_ms=0)
        assert [m.id for m in recovered] == [m.id for m in first_read]

        broker.ack(recovered)
        assert broker.consume(stream, group, max_messages=10, block_ms=0) == []
    finally:
        broker._redis.delete(stream)
        broker.close()


def test_create_broker_selects_redis():
    broker = create_broker(
        Settings(broker_backend="redis", redis_url=TEST_REDIS_URL)
    )
    try:
        assert isinstance(broker, RedisBroker)
    finally:
        broker.close()
