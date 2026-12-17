"""Environment-driven settings shared by the producer, consumer and dashboard."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from .weather import CITIES, City

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _env_float(name: str, default: float) -> float:
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return float(value)


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None or value.strip() == "":
        return default
    return int(value)


@dataclass(frozen=True)
class Settings:
    broker_backend: str = "sqlite"
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "weather.observations"
    kafka_group_id: str = "weather-loader"
    redis_url: str = "redis://localhost:6379/0"
    redis_stream: str = "weather.observations"
    redis_group: str = "weather-loader"
    sqlite_queue_path: str = ".local/queue.db"
    database_url: str = "postgresql://pipeline:pipeline@localhost:5432/pipeline"
    poll_interval_seconds: float = 15.0
    consumer_batch_size: int = 100
    consumer_block_ms: int = 1000
    open_meteo_url: str = "https://api.open-meteo.com/v1/forecast"
    schema_path: str = str(PROJECT_ROOT / "sql" / "schema.sql")
    dashboard_host: str = "0.0.0.0"
    dashboard_port: int = 8000
    cities: tuple[City, ...] = field(default_factory=lambda: CITIES)

    @property
    def backend(self) -> str:
        return self.broker_backend.strip().lower()

    @property
    def topic(self) -> str:
        if self.backend in {"redis", "redis_streams", "redis-streams"}:
            return self.redis_stream
        return self.kafka_topic

    @property
    def consumer_group(self) -> str:
        if self.backend in {"redis", "redis_streams", "redis-streams"}:
            return self.redis_group
        return self.kafka_group_id

    @classmethod
    def from_env(cls) -> "Settings":
        defaults = cls()
        return cls(
            broker_backend=os.getenv("BROKER_BACKEND", defaults.broker_backend),
            kafka_bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", defaults.kafka_bootstrap_servers
            ),
            kafka_topic=os.getenv("KAFKA_TOPIC", defaults.kafka_topic),
            kafka_group_id=os.getenv("KAFKA_GROUP_ID", defaults.kafka_group_id),
            redis_url=os.getenv("REDIS_URL", defaults.redis_url),
            redis_stream=os.getenv("REDIS_STREAM", defaults.redis_stream),
            redis_group=os.getenv("REDIS_GROUP", defaults.redis_group),
            sqlite_queue_path=os.getenv("SQLITE_QUEUE_PATH", defaults.sqlite_queue_path),
            database_url=os.getenv("DATABASE_URL", defaults.database_url),
            poll_interval_seconds=_env_float(
                "POLL_INTERVAL_SECONDS", defaults.poll_interval_seconds
            ),
            consumer_batch_size=_env_int(
                "CONSUMER_BATCH_SIZE", defaults.consumer_batch_size
            ),
            consumer_block_ms=_env_int("CONSUMER_BLOCK_MS", defaults.consumer_block_ms),
            open_meteo_url=os.getenv("OPEN_METEO_URL", defaults.open_meteo_url),
            schema_path=os.getenv("SCHEMA_PATH", defaults.schema_path),
            dashboard_host=os.getenv("DASHBOARD_HOST", defaults.dashboard_host),
            dashboard_port=_env_int("DASHBOARD_PORT", defaults.dashboard_port),
        )
