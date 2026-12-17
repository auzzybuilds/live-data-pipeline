from __future__ import annotations

import pytest

from pipeline.brokers import SQLiteBroker
from pipeline.config import Settings
from pipeline.consumer import BatchResult, process_batch
from pipeline.db import InsertResult


class RecordingStore:
    def __init__(self, fail_insert: bool = False) -> None:
        self.batches: list[dict] = []
        self.insert_calls: list[list] = []
        self.fail_insert = fail_insert

    def insert_observations(self, records):
        records = list(records)
        self.insert_calls.append(records)
        if self.fail_insert:
            raise RuntimeError("database is down")
        return InsertResult(inserted=1, duplicates=len(records) - 1)

    def record_consumer_batch(self, **kwargs):
        self.batches.append(kwargs)


def _settings(tmp_path) -> Settings:
    return Settings(
        broker_backend="sqlite",
        sqlite_queue_path=str(tmp_path / "queue.db"),
        consumer_batch_size=10,
        consumer_block_ms=0,
    )


def test_process_batch_inserts_valid_drops_invalid_and_acks(tmp_path, sample_messages):
    settings = _settings(tmp_path)
    broker = SQLiteBroker(settings.sqlite_queue_path)
    store = RecordingStore()
    try:
        for message in sample_messages:
            broker.publish(settings.topic, message.city, message.to_json())
        broker.publish(settings.topic, "broken", "{not valid json")
        broker.publish(settings.topic, "invalid", '{"city": "Nowhere"}')

        result = process_batch(settings, broker, store)

        assert result == BatchResult(
            messages_received=4,
            rows_inserted=1,
            duplicates_skipped=1,
            invalid_skipped=2,
            duration_ms=result.duration_ms,
        )
        assert result.duration_ms >= 0
        assert len(store.insert_calls) == 1
        assert [m.city for m in store.insert_calls[0]] == ["New York", "London"]

        assert len(store.batches) == 1
        assert store.batches[0]["messages_received"] == 4
        assert store.batches[0]["rows_inserted"] == 1
        assert store.batches[0]["duplicates_skipped"] == 1
        assert store.batches[0]["invalid_skipped"] == 2
        assert store.batches[0]["broker"] == "sqlite"

        # Successful batch: valid and invalid messages are acknowledged.
        assert broker.consume(settings.topic, "g", 10, block_ms=0) == []
    finally:
        broker.close()


def test_process_batch_empty_queue_returns_zeros(tmp_path):
    settings = _settings(tmp_path)
    broker = SQLiteBroker(settings.sqlite_queue_path)
    store = RecordingStore()
    try:
        result = process_batch(settings, broker, store)
        assert result == BatchResult()
        assert store.insert_calls == []
        assert store.batches == []
    finally:
        broker.close()


def test_database_failure_leaves_messages_unacknowledged(tmp_path, sample_messages):
    settings = _settings(tmp_path)
    broker = SQLiteBroker(settings.sqlite_queue_path)
    failing_store = RecordingStore(fail_insert=True)
    try:
        for message in sample_messages:
            broker.publish(settings.topic, message.city, message.to_json())

        with pytest.raises(RuntimeError, match="database is down"):
            process_batch(settings, broker, failing_store)

        # No ack happened, so a healthy consumer can retry the same messages.
        retry_store = RecordingStore()
        result = process_batch(settings, broker, retry_store)
        assert result.messages_received == 2
        assert result.rows_inserted == 1
        assert result.duplicates_skipped == 1
        assert broker.consume(settings.topic, "g", 10, block_ms=0) == []
    finally:
        broker.close()


def test_metrics_failure_does_not_fail_batch(tmp_path, sample_messages):
    settings = _settings(tmp_path)
    broker = SQLiteBroker(settings.sqlite_queue_path)
    store = RecordingStore()
    try:
        broker.publish(settings.topic, "New York", sample_messages[0].to_json())

        def broken_metrics(**_kwargs):
            raise RuntimeError("metrics table unavailable")

        store.record_consumer_batch = broken_metrics  # type: ignore[method-assign]
        result = process_batch(settings, broker, store)
        assert result.messages_received == 1
        assert result.rows_inserted == 1
        assert broker.consume(settings.topic, "g", 10, block_ms=0) == []
    finally:
        broker.close()
