"""Producer: poll Open-Meteo, publish one message per city, record the run."""

from __future__ import annotations

import argparse
import logging
import time
from dataclasses import replace
from datetime import datetime, timezone
from time import perf_counter

import httpx

from .brokers import Broker, create_broker
from .config import Settings
from .db import Store
from .weather import fetch_payload, parse_open_meteo_payload

logger = logging.getLogger("pipeline.producer")


def run_cycle(
    settings: Settings,
    broker: Broker,
    store: Store,
    client: httpx.Client,
) -> bool:
    """Run one fetch -> parse -> publish cycle and persist its outcome."""
    started_at = datetime.now(timezone.utc)
    started_perf = perf_counter()
    records_fetched = 0
    records_published = 0
    status = "ok"
    error: str | None = None

    try:
        fetched_at = datetime.now(timezone.utc)
        payload = fetch_payload(client, settings.open_meteo_url, settings.cities)
        produced_at = datetime.now(timezone.utc)
        messages = parse_open_meteo_payload(
            payload,
            settings.cities,
            fetched_at=fetched_at,
            produced_at=produced_at,
        )
        records_fetched = len(messages)
        for message in messages:
            broker.publish(settings.topic, message.city, message.to_json())
            records_published += 1
        broker.flush()
    except Exception as exc:  # keep the loop alive; failed runs are recorded
        status = "failed"
        error = f"{type(exc).__name__}: {exc}"[:1000]
        logger.exception("Producer cycle failed: %s", error)

    finished_at = datetime.now(timezone.utc)
    duration_ms = max(0, int(round((perf_counter() - started_perf) * 1000)))

    try:
        store.record_ingest_run(
            started_at=started_at,
            finished_at=finished_at,
            broker=settings.backend,
            records_fetched=records_fetched,
            records_published=records_published,
            duration_ms=duration_ms,
            status=status,
            error=error,
        )
    except Exception:
        logger.exception("Could not record ingest run in PostgreSQL")
        return False

    if status == "ok":
        logger.info(
            "Published batch fetched=%d published=%d duration_ms=%d topic=%s",
            records_fetched,
            records_published,
            duration_ms,
            settings.topic,
        )
    return status == "ok"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Poll Open-Meteo and publish weather observations to the queue."
    )
    parser.add_argument(
        "--once", action="store_true", help="Run one fetch/publish cycle and exit."
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=None,
        help="Seconds between polls (overrides POLL_INTERVAL_SECONDS).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    args = build_parser().parse_args(argv)
    settings = Settings.from_env()
    if args.interval is not None:
        settings = replace(settings, poll_interval_seconds=max(0.2, args.interval))

    store = Store(settings.database_url, settings.schema_path)
    store.wait_until_ready()
    store.ensure_schema()
    broker = create_broker(settings)
    client = httpx.Client(timeout=httpx.Timeout(20.0, connect=10.0))

    logger.info(
        "Producer starting backend=%s topic=%s cities=%d interval_s=%.1f",
        settings.backend,
        settings.topic,
        len(settings.cities),
        settings.poll_interval_seconds,
    )

    try:
        if args.once:
            return 0 if run_cycle(settings, broker, store, client) else 1

        while True:
            cycle_started = time.monotonic()
            run_cycle(settings, broker, store, client)
            elapsed = time.monotonic() - cycle_started
            sleep_for = max(0.0, settings.poll_interval_seconds - elapsed)
            if sleep_for > 0:
                time.sleep(sleep_for)
    except KeyboardInterrupt:
        logger.info("Producer stopped")
        return 0
    finally:
        client.close()
        broker.close()


if __name__ == "__main__":
    raise SystemExit(main())
