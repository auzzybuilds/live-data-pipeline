"""Consumer: read queue messages, validate, upsert into PostgreSQL, then ack."""

from __future__ import annotations

import argparse
import logging
import signal
import threading
import time
from dataclasses import dataclass
from time import perf_counter

from pydantic import ValidationError

from .brokers import Broker, create_broker
from .config import Settings
from .db import InsertResult, Store
from .models import WeatherObservationMessage

logger = logging.getLogger("pipeline.consumer")


@dataclass(frozen=True)
class BatchResult:
    messages_received: int = 0
    rows_inserted: int = 0
    duplicates_skipped: int = 0
    invalid_skipped: int = 0
    duration_ms: int = 0


def process_batch(settings: Settings, broker: Broker, store: Store) -> BatchResult:
    """Consume one batch and acknowledge it only after the DB transaction commits."""
    messages = broker.consume(
        settings.topic,
        settings.consumer_group,
        max_messages=settings.consumer_batch_size,
        block_ms=settings.consumer_block_ms,
    )
    if not messages:
        return BatchResult()

    # Time validation, PostgreSQL writes and acknowledgement, not idle polling.
    started_perf = perf_counter()

    valid_records: list[WeatherObservationMessage] = []
    invalid_skipped = 0
    for queued in messages:
        try:
            valid_records.append(WeatherObservationMessage.from_json(queued.payload))
        except (ValidationError, ValueError) as exc:
            invalid_skipped += 1
            first_line = str(exc).splitlines()[0] if str(exc) else type(exc).__name__
            logger.warning("Dropping invalid message id=%s: %s", queued.id, first_line)

    if valid_records:
        # A database error leaves every message unacknowledged for redelivery.
        insert_result: InsertResult = store.insert_observations(valid_records)
    else:
        insert_result = InsertResult(inserted=0, duplicates=0)

    broker.ack(messages)

    duration_ms = max(0, int(round((perf_counter() - started_perf) * 1000)))
    result = BatchResult(
        messages_received=len(messages),
        rows_inserted=insert_result.inserted,
        duplicates_skipped=insert_result.duplicates,
        invalid_skipped=invalid_skipped,
        duration_ms=duration_ms,
    )

    try:
        store.record_consumer_batch(
            broker=settings.backend,
            messages_received=result.messages_received,
            rows_inserted=result.rows_inserted,
            duplicates_skipped=result.duplicates_skipped,
            invalid_skipped=result.invalid_skipped,
            duration_ms=result.duration_ms,
        )
    except Exception:
        # Data is already committed and acknowledged; metrics are best-effort.
        logger.exception("Could not record consumer batch metrics")

    logger.info(
        "Batch received=%d inserted=%d duplicates=%d invalid=%d duration_ms=%d",
        result.messages_received,
        result.rows_inserted,
        result.duplicates_skipped,
        result.invalid_skipped,
        result.duration_ms,
    )
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Consume weather observations from the queue into PostgreSQL."
    )
    parser.add_argument(
        "--once", action="store_true", help="Process one batch and exit."
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    args = build_parser().parse_args(argv)
    settings = Settings.from_env()

    store = Store(settings.database_url, settings.schema_path)
    store.wait_until_ready()
    store.ensure_schema()
    broker = create_broker(settings)

    logger.info(
        "Consumer starting backend=%s topic=%s group=%s batch_size=%d",
        settings.backend,
        settings.topic,
        settings.consumer_group,
        settings.consumer_batch_size,
    )

    stop_event = threading.Event()

    def request_stop(signum: int, _frame: object) -> None:
        logger.info("Received signal %s; stopping after the current batch", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    try:
        if args.once:
            process_batch(settings, broker, store)
            return 0

        while not stop_event.is_set():
            try:
                process_batch(settings, broker, store)
            except Exception:
                logger.exception("Consumer batch failed; messages were not acknowledged")
                stop_event.wait(1.0)
        logger.info("Consumer stopped")
        return 0
    finally:
        broker.close()


if __name__ == "__main__":
    raise SystemExit(main())
