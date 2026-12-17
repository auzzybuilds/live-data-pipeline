"""Queue backends: Kafka (default), Redis Streams, and a SQLite plain queue.

All backends expose the same at-least-once interface. The consumer acknowledges
a batch only after the PostgreSQL transaction commits. Storage is idempotent on
``(city, fetched_at)``, so a redelivered message cannot create a duplicate row.
"""

from __future__ import annotations

import sqlite3
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import Settings


@dataclass
class QueuedMessage:
    """A message handed to the consumer. ``receipt`` is backend-specific."""

    id: str
    key: str | None
    payload: str
    receipt: Any = None


class BrokerError(RuntimeError):
    """Raised when a queue backend cannot complete an operation."""


class Broker(ABC):
    @abstractmethod
    def publish(self, topic: str, key: str | None, payload: str) -> None:
        """Append one message to a topic/stream."""

    def flush(self) -> None:
        """Wait until buffered messages are handed to the broker."""

    @abstractmethod
    def consume(
        self, topic: str, group: str, max_messages: int, block_ms: int = 1000
    ) -> list[QueuedMessage]:
        """Read up to ``max_messages`` unacknowledged messages."""

    @abstractmethod
    def ack(self, messages: list[QueuedMessage]) -> None:
        """Acknowledge every message in a successfully processed batch."""

    @abstractmethod
    def close(self) -> None:
        """Release client resources."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class SQLiteBroker(Broker):
    """Single-consumer durable queue backed by SQLite.

    This is the no-Docker fallback. Rows stay visible to ``consume`` until
    ``ack`` marks them consumed, which gives at-least-once delivery on restart.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.path), timeout=30.0, isolation_level=None)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS queue_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                topic TEXT NOT NULL,
                msg_key TEXT,
                payload TEXT NOT NULL,
                created_at TEXT NOT NULL,
                consumed_at TEXT
            )
            """
        )
        self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_queue_pending
            ON queue_messages (topic, consumed_at, id)
            """
        )

    def publish(self, topic: str, key: str | None, payload: str) -> None:
        self._conn.execute(
            "INSERT INTO queue_messages (topic, msg_key, payload, created_at) VALUES (?, ?, ?, ?)",
            (topic, key, payload, _utc_now_iso()),
        )

    def consume(
        self, topic: str, group: str, max_messages: int, block_ms: int = 1000
    ) -> list[QueuedMessage]:
        # The plain queue is intentionally single-consumer, so ``group`` is unused.
        del group
        deadline = time.monotonic() + max(block_ms, 0) / 1000
        while True:
            rows = self._conn.execute(
                """
                SELECT id, msg_key, payload
                FROM queue_messages
                WHERE topic = ? AND consumed_at IS NULL
                ORDER BY id
                LIMIT ?
                """,
                (topic, max_messages),
            ).fetchall()
            if rows or time.monotonic() >= deadline:
                break
            time.sleep(0.05)
        return [
            QueuedMessage(id=str(row[0]), key=row[1], payload=row[2], receipt=row[0])
            for row in rows
        ]

    def ack(self, messages: list[QueuedMessage]) -> None:
        ids = [message.receipt for message in messages]
        if not ids:
            return
        placeholders = ",".join("?" for _ in ids)
        self._conn.execute(
            f"UPDATE queue_messages SET consumed_at = ? "
            f"WHERE id IN ({placeholders}) AND consumed_at IS NULL",
            (_utc_now_iso(), *ids),
        )

    def close(self) -> None:
        self._conn.close()


class KafkaBroker(Broker):
    """Kafka producer/consumer using librdkafka (via confluent-kafka)."""

    def __init__(self, bootstrap_servers: str) -> None:
        from confluent_kafka import Consumer, KafkaError, Producer

        self._bootstrap_servers = bootstrap_servers
        self._Consumer = Consumer
        self._KafkaError = KafkaError
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "weather-producer",
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 5,
            }
        )
        self._consumer: Any = None
        self._group: str | None = None
        self._subscribed_topic: str | None = None

    def publish(self, topic: str, key: str | None, payload: str) -> None:
        from confluent_kafka import KafkaException

        try:
            self._producer.produce(
                topic,
                key=key.encode("utf-8") if key is not None else None,
                value=payload.encode("utf-8"),
            )
        except BufferError as exc:
            self._producer.poll(1)
            try:
                self._producer.produce(
                    topic,
                    key=key.encode("utf-8") if key is not None else None,
                    value=payload.encode("utf-8"),
                )
            except Exception as retry_exc:
                raise BrokerError(f"Kafka producer buffer full: {retry_exc}") from retry_exc
        except KafkaException as exc:
            raise BrokerError(f"Kafka publish failed: {exc}") from exc
        self._producer.poll(0)

    def flush(self) -> None:
        from confluent_kafka import KafkaException

        try:
            remaining = self._producer.flush(15)
        except KafkaException as exc:
            raise BrokerError(f"Kafka flush failed: {exc}") from exc
        if remaining:
            raise BrokerError(f"{remaining} Kafka messages were not delivered")

    def _ensure_consumer(self, topic: str, group: str) -> None:
        if (
            self._consumer is not None
            and self._group == group
            and self._subscribed_topic == topic
        ):
            return
        if self._consumer is not None:
            self._consumer.close()
        self._consumer = self._Consumer(
            {
                "bootstrap.servers": self._bootstrap_servers,
                "group.id": group,
                "client.id": "weather-consumer",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "max.poll.interval.ms": 300000,
            }
        )
        self._consumer.subscribe([topic])
        self._group = group
        self._subscribed_topic = topic

    def _decode(self, message: Any) -> QueuedMessage:
        error = message.error()
        if error is not None:
            raise BrokerError(f"Kafka consume error: {error}")
        key = message.key()
        return QueuedMessage(
            id=f"{message.partition()}:{message.offset()}",
            key=key.decode("utf-8") if isinstance(key, bytes) else None,
            payload=message.value().decode("utf-8") if message.value() is not None else "",
            receipt=message,
        )

    def consume(
        self, topic: str, group: str, max_messages: int, block_ms: int = 1000
    ) -> list[QueuedMessage]:
        from confluent_kafka import KafkaException

        self._ensure_consumer(topic, group)
        assert self._consumer is not None
        messages: list[QueuedMessage] = []
        try:
            first = self._consumer.poll(max(block_ms, 0) / 1000)
            if first is None:
                return []
            if first.error():
                if first.error().code() != self._KafkaError._PARTITION_EOF:
                    raise BrokerError(f"Kafka consume error: {first.error()}")
            else:
                messages.append(self._decode(first))

            while len(messages) < max_messages:
                nxt = self._consumer.poll(0.05)
                if nxt is None:
                    break
                if nxt.error():
                    if nxt.error().code() == self._KafkaError._PARTITION_EOF:
                        continue
                    raise BrokerError(f"Kafka consume error: {nxt.error()}")
                messages.append(self._decode(nxt))
        except KafkaException as exc:
            raise BrokerError(f"Kafka consume failed: {exc}") from exc
        return messages

    def ack(self, messages: list[QueuedMessage]) -> None:
        if not messages:
            return
        if self._consumer is None:
            raise BrokerError("cannot ack before consuming")
        from confluent_kafka import KafkaException

        # A poll batch can span partitions. Commit the highest offset read in
        # each partition so every message in the batch is covered.
        last_by_partition: dict[int, Any] = {}
        for message in messages:
            last_by_partition[message.receipt.partition()] = message.receipt
        try:
            for raw in last_by_partition.values():
                self._consumer.commit(message=raw, asynchronous=False)
        except KafkaException as exc:
            raise BrokerError(f"Kafka commit failed: {exc}") from exc

    def close(self) -> None:
        if self._consumer is not None:
            self._consumer.close()
            self._consumer = None
        self._producer.flush(5)


class RedisBroker(Broker):
    """Redis Streams backend using a consumer group and explicit XACK."""

    CONSUMER_NAME = "weather-loader-1"

    def __init__(self, url: str) -> None:
        import redis

        self._redis = redis.Redis.from_url(
            url, decode_responses=True, socket_timeout=10, socket_connect_timeout=5
        )
        self._groups: set[tuple[str, str]] = set()

    def publish(self, topic: str, key: str | None, payload: str) -> None:
        from redis.exceptions import RedisError

        try:
            self._redis.xadd(topic, {"key": key or "", "payload": payload})
        except RedisError as exc:
            raise BrokerError(f"Redis XADD failed: {exc}") from exc

    def _ensure_group(self, stream: str, group: str) -> None:
        if (stream, group) in self._groups:
            return
        from redis.exceptions import RedisError, ResponseError

        try:
            self._redis.xgroup_create(stream, group, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise BrokerError(f"Redis XGROUP CREATE failed: {exc}") from exc
        except RedisError as exc:
            raise BrokerError(f"Redis XGROUP CREATE failed: {exc}") from exc
        self._groups.add((stream, group))

    def consume(
        self, topic: str, group: str, max_messages: int, block_ms: int = 1000
    ) -> list[QueuedMessage]:
        from redis.exceptions import RedisError

        self._ensure_group(topic, group)
        try:
            # Recover this consumer's unacknowledged entries before reading new ones.
            pending = self._redis.xreadgroup(
                group, self.CONSUMER_NAME, {topic: "0"}, count=max_messages
            )
        except RedisError as exc:
            raise BrokerError(f"Redis XREADGROUP failed: {exc}") from exc
        # Redis returns [[stream, []]] even when there are no pending entries.
        response = [item for item in (pending or []) if item[1]]
        if not response:
            kwargs: dict[str, Any] = {"count": max_messages}
            if block_ms > 0:
                kwargs["block"] = block_ms
            try:
                response = self._redis.xreadgroup(
                    group, self.CONSUMER_NAME, {topic: ">"}, **kwargs
                )
            except RedisError as exc:
                raise BrokerError(f"Redis XREADGROUP failed: {exc}") from exc

        messages: list[QueuedMessage] = []
        for _stream, entries in response or []:
            for entry_id, fields in entries:
                messages.append(
                    QueuedMessage(
                        id=entry_id,
                        key=fields.get("key") or None,
                        payload=fields.get("payload", ""),
                        receipt=(topic, group, entry_id),
                    )
                )
        return messages

    def ack(self, messages: list[QueuedMessage]) -> None:
        if not messages:
            return
        from redis.exceptions import RedisError

        try:
            for message in messages:
                stream, group, entry_id = message.receipt
                self._redis.xack(stream, group, entry_id)
        except RedisError as exc:
            raise BrokerError(f"Redis XACK failed: {exc}") from exc

    def close(self) -> None:
        self._redis.close()


def create_broker(settings: Settings) -> Broker:
    """Build the queue backend selected by ``BROKER_BACKEND``."""
    backend = settings.backend
    if backend == "kafka":
        return KafkaBroker(settings.kafka_bootstrap_servers)
    if backend in {"redis", "redis_streams", "redis-streams"}:
        return RedisBroker(settings.redis_url)
    if backend in {"sqlite", "sqlite_queue", "plain", "plain_queue"}:
        return SQLiteBroker(settings.sqlite_queue_path)
    raise ValueError(
        f"unknown BROKER_BACKEND {settings.broker_backend!r}; "
        "use kafka, redis, or sqlite"
    )
