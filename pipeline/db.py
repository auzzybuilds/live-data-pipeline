"""PostgreSQL storage, idempotent writes and dashboard queries."""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

import psycopg
from psycopg.rows import dict_row

OBSERVATION_COLUMNS = (
    "event_id",
    "city",
    "country_code",
    "latitude",
    "longitude",
    "observed_at",
    "fetched_at",
    "produced_at",
    "temperature_c",
    "apparent_temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "wind_speed_kmh",
    "weather_code",
    "condition",
    "is_day",
    "source",
)


@dataclass(frozen=True)
class InsertResult:
    inserted: int
    duplicates: int


class Store:
    """Thin PostgreSQL repository. Each method uses a short-lived connection."""

    def __init__(self, dsn: str, schema_path: str | Path | None = None) -> None:
        self.dsn = dsn
        self.schema_path = (
            Path(schema_path)
            if schema_path is not None
            else Path(__file__).resolve().parents[1] / "sql" / "schema.sql"
        )

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn, row_factory=dict_row)

    def wait_until_ready(self, timeout_seconds: float = 30.0) -> None:
        """Poll PostgreSQL until a connection succeeds or the timeout expires."""
        deadline = time.monotonic() + timeout_seconds
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            try:
                with self.connect() as conn:
                    conn.execute("SELECT 1")
                return
            except psycopg.OperationalError as exc:
                last_error = exc
                time.sleep(0.5)
        raise TimeoutError(
            f"PostgreSQL was not ready after {timeout_seconds:.0f}s: {last_error}"
        )

    def ensure_schema(self) -> None:
        sql = self.schema_path.read_text(encoding="utf-8")
        with self.connect() as conn:
            # Serialize concurrent schema creation from producer/consumer/dashboard.
            conn.execute("SELECT pg_advisory_xact_lock(727271)")
            conn.execute(sql)

    def ping(self) -> bool:
        try:
            with self.connect() as conn:
                conn.execute("SELECT 1")
            return True
        except psycopg.Error:
            return False

    def insert_observations(
        self, records: Iterable[Any]
    ) -> InsertResult:
        """Insert messages idempotently, returning inserted and duplicate counts."""
        rows = [
            record.to_record() if hasattr(record, "to_record") else dict(record)
            for record in records
        ]
        if not rows:
            return InsertResult(inserted=0, duplicates=0)

        columns = ", ".join(OBSERVATION_COLUMNS)
        placeholders = ", ".join(["%s"] * len(OBSERVATION_COLUMNS))
        sql = (
            f"INSERT INTO weather_observations ({columns}) VALUES ({placeholders}) "
            "ON CONFLICT (city, fetched_at) DO NOTHING"
        )
        inserted = 0
        with self.connect() as conn:
            with conn.cursor() as cur:
                for row in rows:
                    cur.execute(sql, tuple(row[column] for column in OBSERVATION_COLUMNS))
                    inserted += cur.rowcount
        return InsertResult(inserted=inserted, duplicates=len(rows) - inserted)

    def record_ingest_run(
        self,
        *,
        started_at: datetime,
        finished_at: datetime,
        broker: str,
        records_fetched: int,
        records_published: int,
        duration_ms: int,
        status: str,
        error: str | None = None,
    ) -> None:
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO ingest_runs (
                    started_at, finished_at, broker, records_fetched,
                    records_published, duration_ms, status, error
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    started_at,
                    finished_at,
                    broker,
                    records_fetched,
                    records_published,
                    duration_ms,
                    status,
                    error,
                ),
            )

    def record_consumer_batch(
        self,
        *,
        broker: str,
        messages_received: int,
        rows_inserted: int,
        duplicates_skipped: int,
        invalid_skipped: int,
        duration_ms: int,
    ) -> None:
        with self.connect() as conn:
            conn.execute(
                """
                INSERT INTO consumer_batches (
                    broker, messages_received, rows_inserted, duplicates_skipped,
                    invalid_skipped, duration_ms
                ) VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    broker,
                    messages_received,
                    rows_inserted,
                    duplicates_skipped,
                    invalid_skipped,
                    duration_ms,
                ),
            )

    def stats(self, minutes: int = 15) -> dict[str, Any]:
        sql = """
        WITH latency AS (
            SELECT extract(epoch FROM (ingested_at - produced_at)) * 1000.0 AS latency_ms
            FROM weather_observations
        ),
        consumer AS (
            SELECT
                count(*)::int AS batches,
                coalesce(sum(messages_received), 0)::int AS messages_received,
                coalesce(sum(rows_inserted), 0)::int AS rows_inserted,
                coalesce(sum(duplicates_skipped), 0)::int AS duplicates_skipped,
                coalesce(sum(invalid_skipped), 0)::int AS invalid_skipped,
                coalesce(round(avg(duration_ms)::numeric, 2), 0)::float8 AS avg_batch_duration_ms,
                max(consumed_at) AS last_batch_at
            FROM consumer_batches
        ),
        producer AS (
            SELECT
                count(*) FILTER (WHERE status = 'ok')::int AS ok_runs,
                count(*) FILTER (WHERE status = 'failed')::int AS failed_runs,
                coalesce(sum(records_published) FILTER (WHERE status = 'ok'), 0)::int AS records_published,
                max(finished_at) FILTER (WHERE status = 'ok') AS last_run_at
            FROM ingest_runs
        ),
        latest AS (
            SELECT
                (SELECT broker FROM consumer_batches ORDER BY id DESC LIMIT 1) AS consumer_broker,
                (SELECT broker FROM ingest_runs ORDER BY id DESC LIMIT 1) AS producer_broker
        )
        SELECT
            (SELECT count(*) FROM weather_observations)::int AS observations_total,
            (SELECT count(DISTINCT city) FROM weather_observations)::int AS cities_reporting,
            (SELECT count(*) FROM weather_observations
             WHERE fetched_at >= now() - make_interval(mins => %(minutes)s))::int AS observations_in_window,
            (SELECT round(percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms)::numeric, 2)::float8
             FROM latency) AS median_latency_ms,
            (SELECT round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)::numeric, 2)::float8
             FROM latency) AS p95_latency_ms,
            (SELECT max(fetched_at) FROM weather_observations) AS latest_fetch_at,
            (SELECT max(ingested_at) FROM weather_observations) AS latest_ingest_at,
            consumer.batches AS consumer_batches_total,
            consumer.messages_received AS messages_consumed_total,
            consumer.rows_inserted AS rows_inserted_total,
            consumer.duplicates_skipped AS duplicates_skipped_total,
            consumer.invalid_skipped AS invalid_skipped_total,
            consumer.avg_batch_duration_ms,
            consumer.last_batch_at,
            producer.ok_runs AS producer_runs_ok,
            producer.failed_runs AS producer_runs_failed,
            producer.records_published AS producer_records_published_total,
            producer.last_run_at AS last_producer_run_at,
            latest.consumer_broker,
            latest.producer_broker
        FROM consumer
        CROSS JOIN producer
        CROSS JOIN latest
        """
        with self.connect() as conn:
            row = conn.execute(sql, {"minutes": minutes}).fetchone()
        return dict(row) if row is not None else {}

    def recent_runs(self, limit: int = 12) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT id, started_at, finished_at, broker, records_fetched,
                       records_published, duration_ms, status, error
                FROM ingest_runs
                ORDER BY id DESC
                LIMIT %s
                """,
                (limit,),
            ).fetchall()
        return [dict(row) for row in rows]

    def recent_consumer_batches(self, limit: int = 12) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT id, consumed_at, broker, messages_received, rows_inserted,
                       duplicates_skipped, invalid_skipped, duration_ms
                FROM consumer_batches
                ORDER BY id DESC
                LIMIT %s
                """,
                (limit,),
            ).fetchall()
        return [dict(row) for row in rows]

    def latest_by_city(self) -> list[dict[str, Any]]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT DISTINCT ON (city)
                       city, country_code, temperature_c, apparent_temperature_c,
                       relative_humidity_pct, precipitation_mm, wind_speed_kmh,
                       weather_code, condition, is_day, observed_at, fetched_at
                FROM weather_observations
                ORDER BY city, fetched_at DESC
                """
            ).fetchall()
        result = [dict(row) for row in rows]
        result.sort(key=lambda row: float(row["temperature_c"]), reverse=True)
        return result

    def temperature_series(self, minutes: int = 15) -> dict[str, Any]:
        with self.connect() as conn:
            rows = conn.execute(
                """
                SELECT city, fetched_at, temperature_c
                FROM weather_observations
                WHERE fetched_at >= now() - make_interval(mins => %s)
                ORDER BY fetched_at ASC, city ASC
                """,
                (minutes,),
            ).fetchall()

        timestamps: list[datetime] = sorted({row["fetched_at"] for row in rows})
        index = {timestamp: position for position, timestamp in enumerate(timestamps)}
        by_city: dict[str, list[float | None]] = {}
        for row in rows:
            values = by_city.setdefault(row["city"], [None] * len(timestamps))
            values[index[row["fetched_at"]]] = round(float(row["temperature_c"]), 2)

        return {
            "labels": [timestamp.isoformat() for timestamp in timestamps],
            "datasets": [
                {"city": city, "data": values}
                for city, values in sorted(by_city.items())
            ],
        }

    def overview(self, minutes: int = 15, limit: int = 12) -> dict[str, Any]:
        return {
            "window_minutes": minutes,
            "stats": self.stats(minutes),
            "series": self.temperature_series(minutes),
            "latest": self.latest_by_city(),
            "runs": self.recent_runs(limit),
            "consumer_batches": self.recent_consumer_batches(limit),
        }
