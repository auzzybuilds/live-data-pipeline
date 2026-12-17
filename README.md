# Skyline — Live Weather Data Pipeline

Polls live weather for 8 cities, streams one message per city through a queue, stores validated snapshots in PostgreSQL, and serves a dashboard that refreshes every 3 seconds.

`Python 3.12` · `FastAPI` · `Kafka (KRaft)` · `Redis Streams` · `PostgreSQL 16` · `Docker Compose` · `Chart.js` · `pytest`

## What it does

- Polls the public [Open-Meteo](https://open-meteo.com/) current-conditions API for **8 cities** in one request: New York, London, Lagos, Tokyo, Sydney, Sao Paulo, Cape Town, Reykjavik.
- Publishes one JSON message per city (keyed by city) to a queue topic.
- Consumes messages, validates them with Pydantic, and writes them to PostgreSQL via idempotent `ON CONFLICT DO NOTHING`.
- Serves a FastAPI API and dashboard: temperature trend, wind-speed bars, latest conditions, pipeline health.
- Runs with one command on Kafka + PostgreSQL via Docker Compose, or with the documented fallback (Redis Streams or a SQLite plain queue + PostgreSQL). The demo below used the SQLite fallback.

## Architecture

```text
Open-Meteo API (8 cities) ──GET every POLL_INTERVAL_SECONDS──► Producer (pipeline/producer.py)
                                                                 fetch → parse → publish
                                                                 record ingest_runs
      ▼ topic weather.observations (key = city), at-least-once delivery
Queue: Apache Kafka (Compose default) | Redis Streams | SQLite plain queue (local fallback)
      ▼
Consumer (pipeline/consumer.py): validate → INSERT ... ON CONFLICT DO NOTHING → ack → metrics
      ▼
PostgreSQL 16: weather_observations · ingest_runs · consumer_batches
      ▼ latest per city, 15-minute series, latency percentiles, run stats
Dashboard: FastAPI /api/overview + static page + Chart.js, refresh every 3 s
```

| Table | Grain | Purpose |
| --- | --- | --- |
| `weather_observations` | one row per city per poll, `UNIQUE (city, fetched_at)` | validated snapshots and timings |
| `ingest_runs` | one row per producer poll | success/failure, counts, duration, error |
| `consumer_batches` | one row per non-empty consumer batch | received/inserted/duplicate/invalid counts, ms |

## Run it

### A — Docker Compose (Kafka + PostgreSQL, one command)

Needs Docker Engine with Compose v2 and ~1.5 GB free RAM.

```bash
docker compose up --build     # open http://localhost:8000
docker compose logs -f producer consumer dashboard
POLL_INTERVAL_SECONDS=5 docker compose up --build
docker compose down           # add -v to wipe data
```

Services: `kafka` (`apache/kafka:3.9.0`, single-node KRaft, 3 partitions, port 9092), `postgres` (`postgres:16-alpine`, port 5432), `producer`, `consumer`, `dashboard` (port 8000). The three Python services share one Dockerfile; only the command differs. Compose waits on `pg_isready` and `kafka-topics.sh --list`.

> **Run status:** Docker was not available in the build environment, so this Compose stack was **not executed**. The YAML was parsed locally and Kafka settings were checked against the official `apache/kafka` example. Run it on a Docker machine before presenting it.

### B — Local fallback (no Docker; used for the results below)

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/python scripts/local_postgres.py    # writes .local/database_url
export DATABASE_URL="<DSN from .local/database_url>"
export BROKER_BACKEND=sqlite SQLITE_QUEUE_PATH=.local/queue.db POLL_INTERVAL_SECONDS=3
# three terminals with the same exports:
.venv/bin/python -m pipeline.consumer
.venv/bin/python -m pipeline.producer
DASHBOARD_PORT=3000 .venv/bin/python -m pipeline.dashboard   # http://localhost:3000
```

Redis Streams: `BROKER_BACKEND=redis`, `REDIS_URL=redis://localhost:6379/0`, `REDIS_STREAM=weather.observations`, `REDIS_GROUP=weather-loader`. External Kafka: `BROKER_BACKEND=kafka`, `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`. All variables are in `.env.example`; the producer also takes `--once` and `--interval`.

## Tests

```bash
.venv/bin/pytest -q                  # integration tests skip without TEST_DATABASE_URL
export TEST_DATABASE_URL="postgresql://user:pass@localhost:5432/pipeline_test"
.venv/bin/pytest -q                  # all tests, including real PostgreSQL
```

Latest run: **45 passed, 1 warning in 0.74 s**. The warning is a Starlette `TestClient` deprecation notice about `httpx`, not a failure. The 4 tests in `test_postgres_store.py` ran against real PostgreSQL.

- `test_weather.py`, `test_models.py`: request params, WMO labels, multi-city parsing, error payloads, UTC normalization, bounds, extra fields.
- `test_sqlite_broker.py`: publish/consume/ack, redelivery before ack, topic isolation, batch limit, backend factory.
- `test_consumer.py`, `test_producer.py`: valid/invalid/duplicate counts, commit-before-ack, DB failure leaves messages pending, metrics failure isolation, failure records.
- `test_postgres_store.py`, `test_dashboard.py`: idempotent insert, dedupe counts, overview, latest-per-city, time windows, schema idempotence, static assets, query validation, cache header, health/DB 503s.

