# Skyline — Live Weather Data Pipeline

Polls Open-Meteo for 8 cities, streams messages through a queue, stores snapshots in PostgreSQL, and serves a live dashboard.

`Python 3.12` · `FastAPI` · `Kafka` · `Redis Streams` · `PostgreSQL 16` · `Docker Compose` · `pytest`

## What it does

- Polls [Open-Meteo](https://open-meteo.com/) current conditions for 8 cities in one request (New York, London, Lagos, Tokyo, Sydney, Sao Paulo, Cape Town, Reykjavik).
- Publishes one JSON message per city (key = city) to `weather.observations`; a consumer validates with Pydantic and inserts with `ON CONFLICT DO NOTHING`. A FastAPI API and dashboard show temperature, wind, latest conditions, and health.

## Architecture

```text
Open-Meteo (8 cities) → Producer: parse, key=city, ingest_runs
  ▼ Queue: Kafka | Redis Streams | SQLite (at-least-once)
Consumer: validate → ON CONFLICT DO NOTHING → ack → metrics
  ▼ PostgreSQL 16 → FastAPI /api/overview + Chart.js (3 s refresh)
```

## Run it

**Docker Compose (one command).** Needs Compose v2 and ~1.5 GB RAM; open localhost:8000.

```bash
docker compose up --build
docker compose down
```

Stack: `apache/kafka:3.9.0` (KRaft), `postgres:16-alpine`, `producer`, `consumer`, `dashboard` (8000). **Docker was unavailable where this was built, so the Compose stack was not executed** (YAML parsed; Kafka settings checked against docs).

**Local fallback (used for results).**

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/python scripts/local_postgres.py
export DATABASE_URL="<DSN from .local/database_url>"
export BROKER_BACKEND=sqlite SQLITE_QUEUE_PATH=.local/queue.db POLL_INTERVAL_SECONDS=3
.venv/bin/python -m pipeline.consumer
.venv/bin/python -m pipeline.producer
DASHBOARD_PORT=3000 .venv/bin/python -m pipeline.dashboard
```

Other queues: see `.env.example`.

## Tests

`.venv/bin/pytest -q` — **45 passed, 1 warning in 0.74 s** (Starlette/httpx deprecation). Set `TEST_DATABASE_URL` to an empty Postgres DB to include the 4 real-Postgres integration tests. Covers parsing, validation, queue ack/redelivery, dedupe, schema, and dashboard.

## Results from a real run

**2026-12-17, 11:07:39 – 11:10:57 UTC** (3 min 18 s, every 3 s): Open-Meteo → SQLite queue → PostgreSQL via `pgserver` 0.1.4 → FastAPI on port 3000.

| Metric | Value |
| --- | --- |
| Producer cycles / messages | 67 ok, 0 failed / 536 published |
| Consumer batches / rows | 81 / 536 observations, 8 cities |
| Duplicates / invalid | 1 (replay) / 0 |
| Latency (produced → committed) | median 31.36 ms, P95 53.39 ms |
| Queue after stop | 536 total, 0 pending |

![Skyline live dashboard](docs/dashboard.webp)

Full numbers, timings, replay proof, and the latest snapshot are in [docs/RESULTS.md](docs/RESULTS.md). **Not run:** Compose, Kafka, Redis, standalone Postgres.

## What I learned, limits, next steps

- **Ack after commit; dedupe in DB.** At-least-once plus `UNIQUE (city, fetched_at)` gives effectively-once storage; DB errors leave messages pending. `observed_at` is source time; `fetched_at` is poll time and snapshot identity.
- **One queue API.** `brokers.py` exposes `publish / consume / ack / close` for all three queues; Kafka keeps per-city order and commits the highest offset per partition after the DB commit.
- **Not verified / next:** Compose, Kafka, Redis Streams (SQLite is single-consumer; Redis crash recovery needs `XAUTOCLAIM`). Next: SSE/WebSockets, retention, crypto source, TLS/SASL, migrations, CI.

## How it works

1. **Source (`weather.py`).** One GET fetches `current` fields for all cities. The parser rejects API errors, wrong counts, and missing fields, converts to UTC, labels WMO codes, and emits one message per city sharing `fetched_at`.
2. **Producer (`models.py`, `producer.py`).** Pydantic v2 validates bounds, extra fields, and timezone. `run_cycle()` fetches, parses, publishes `key=city`, flushes, and records `ingest_runs`; failures do not kill the loop.
3. **Queues (`brokers.py`).** Kafka: `acks=all`, manual commits, highest offset per partition after DB commit. Redis: `XADD`/`XREADGROUP`/`XACK`. SQLite: rows stay pending until `ack`.
4. **Consumer + DB (`consumer.py`, `db.py`).** Invalid messages are counted and dropped; valid rows insert in one transaction; DB errors prevent ack. `insert_observations()` uses `ON CONFLICT (city, fetched_at) DO NOTHING`; `ensure_schema()` uses an advisory lock.
5. **Dashboard (`dashboard.py`, `static/`).** Lifespan waits for PostgreSQL; `/api/health` checks `SELECT 1`; `/api/overview` validates params; `app.js` polls every 3 s. Tests use mocks, temp SQLite, and real PostgreSQL.
6. **Interview:** *Exactly-once?* No: at-least-once plus a unique key gives effectively-once storage. *Crash before ack?* Redelivery counts as duplicate. *Why a queue?* Decoupling, buffering, replay, per-city order. *Verified?* 45 tests and a live run; Kafka/Redis/Compose were not run here.
