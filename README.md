# Skyline — Live Weather Data Pipeline

[![CI](https://github.com/auzzybuilds/live-data-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/auzzybuilds/live-data-pipeline/actions/workflows/ci.yml)

Polls Open-Meteo for 8 cities, streams snapshots through an at-least-once queue into PostgreSQL, and serves a live FastAPI dashboard.

![Dashboard chart snapshot](docs/dashboard.svg)

## Measured run (2026-12-17)

Real run: 11:07:39–11:10:57 UTC (3 min 18 s, poll every 3 s). Open-Meteo live API → SQLite queue → PostgreSQL via `pgserver` 0.1.4 → FastAPI dashboard on port 3000. Full log and snapshot values: [docs/RESULTS.md](docs/RESULTS.md).

| Metric | Result |
| --- | --- |
| Producer cycles | 67 ok, 0 failed |
| Messages published | 536 (8 cities × 67 polls) |
| Consumer batches / rows | 81 / 536 observations across 8 cities |
| Duplicates / invalid dropped | 1 (replay check) / 0 |
| End-to-end latency (produced → committed) | median 31.36 ms, P95 53.39 ms |
| Queue after stop | 536 total, 0 pending |

The measured run used the SQLite queue. Redis Streams is implemented, tested and recovers this consumer's unacknowledged entries before new reads. Kafka is implemented and configured for Docker Compose, but Kafka and the Compose stack were not run in this environment. CI runs the unit tests, the real PostgreSQL and Redis integration tests, and validates the Compose file.

## Stack

Python 3.12, FastAPI, Pydantic, PostgreSQL 16, Redis Streams, Kafka, SQLite, Docker Compose, pytest.

## Run it

### Docker Compose

Needs Compose v2 and about 1.5 GB RAM. This starts Kafka (KRaft), PostgreSQL, producer, consumer and the dashboard.

```bash
docker compose up --build
```

Open <http://localhost:8000>. Stop with `docker compose down`.

### Local fallback (used for the measured run)

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/python scripts/local_postgres.py
export DATABASE_URL="$(cat .local/database_url)"
export BROKER_BACKEND=sqlite SQLITE_QUEUE_PATH=.local/queue.db POLL_INTERVAL_SECONDS=3
```

Run each command in its own terminal from the repository root:

```bash
.venv/bin/python -m pipeline.consumer
.venv/bin/python -m pipeline.producer
DASHBOARD_PORT=3000 .venv/bin/python -m pipeline.dashboard
```

Open <http://localhost:3000>. `Makefile` also has `make install`, `make local-db`, `make producer`, `make consumer`, `make dashboard` and `make test`. Other broker settings are listed in [.env.example](.env.example).

## Tests

```bash
.venv/bin/pytest -q
```

Local result with PostgreSQL and Redis test URLs set: **47 passed in 0.71 s**.

```bash
TEST_DATABASE_URL="$(cat .local/database_url)" TEST_REDIS_URL=redis://localhost:6379/15 .venv/bin/pytest -q
```

Without `TEST_DATABASE_URL` or `TEST_REDIS_URL`, the PostgreSQL and Redis integration modules are skipped. Tests cover Open-Meteo parsing, Pydantic validation, SQLite and Redis queue publish/consume/ack/pending recovery, PostgreSQL dedupe and overview queries, producer failure recording and dashboard endpoints.

## How it works

1. **Fetch and parse (`weather.py`).** One request fetches current conditions for all 8 cities. The parser rejects API errors, wrong location counts and missing fields, normalizes timestamps to UTC and emits one message per city sharing `fetched_at`.
2. **Produce (`producer.py`).** Pydantic validates each message, the producer publishes with `key=city`, flushes the broker and records the outcome in `ingest_runs`. Failed cycles are logged and do not stop the loop.
3. **Queue (`brokers.py`).** All backends use `publish / consume / ack / close`. SQLite keeps rows pending until ack. Redis uses `XREADGROUP` + `XACK` and retries this consumer's pending entries first. Kafka uses `acks=all`, manual offset commits and commits the highest offset per partition after the database commit.
4. **Consume (`consumer.py`, `db.py`).** Invalid messages are counted and dropped. Valid rows insert in one transaction with `ON CONFLICT (city, fetched_at) DO NOTHING`. The broker ack happens only after the database transaction commits, so a database error leaves messages for redelivery and duplicates are skipped.
5. **Serve (`dashboard.py`, `static/`).** FastAPI checks PostgreSQL with `SELECT 1`; `/api/overview` returns stats, tables, recent batches and a temperature series. The dashboard polls every 3 seconds.

## Limits and next steps

- **Kafka and Compose are not live-verified here.** The Kafka adapter follows the confluent-kafka producer/consumer API and the Compose file is validated in CI, but no Kafka broker ran locally. Redis Streams ran only through integration tests, not the 3-minute measured run.
- **Redis pending recovery is per consumer name.** Another consumer would need `XAUTOCLAIM` or `XTRIM` retention to recover stale pending entries.
- **SQLite is single-consumer.** It is a zero-dependency local fallback, not a production queue.
- **No schema migrations, retention policy, TLS/SASL or cloud deployment yet.** Those are the next production steps.

## Project structure

```text
live-data-pipeline/
├── pipeline/
│   ├── weather.py       # Open-Meteo request, parsing, WMO labels
│   ├── models.py        # Pydantic message contract
│   ├── producer.py      # Poll, publish, record ingest runs
│   ├── brokers.py       # Kafka, Redis Streams and SQLite queue adapters
│   ├── consumer.py      # Validate, insert, ack, record batch metrics
│   ├── db.py            # PostgreSQL schema, inserts and dashboard queries
│   ├── dashboard.py     # FastAPI dashboard API
│   └── static/          # Dashboard HTML, CSS, JS
├── tests/               # 47 tests when Postgres + Redis are configured
├── docs/RESULTS.md      # Full measured run and replay check
├── docs/dashboard.svg   # Chart snapshot from the measured overview
├── sql/schema.sql
├── scripts/local_postgres.py
├── Dockerfile
├── docker-compose.yml
└── .github/workflows/ci.yml
```

## License

MIT © 2026 Auzzy. See [LICENSE](LICENSE).
