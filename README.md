# Skyline

## What is inside (and what I learned)

- **Ack after commit; dedupe in the DB.** At-least-once delivery plus `UNIQUE (city, fetched_at)` gives effectively-once storage. A DB error leaves messages pending; redelivery counts as duplicate without adding a row.
- **Two timestamps.** `observed_at` is source time; `fetched_at` is poll time and snapshot identity, so the 15-minute source cache does not collapse polls into one row.
- **Stable key.** `fetched_at` is set once per poll and reused on retries.
- **City keys.** Kafka preserves per-city order; `ack()` commits the highest offset per partition after the DB commit.
- **Observability.** `ingest_runs` and `consumer_batches` drive the health panel from SQL.
- **One queue interface.** `brokers.py` implements `publish / consume / ack / close` for Kafka, Redis Streams, SQLite; switching is one env var.
- **No frontend build.** Plain HTML/CSS/JS with pinned Chart.js 4.4.7 from jsDelivr.

## Limitations and next steps

- **Unverified here:** Docker Compose, Kafka, Redis Streams. Run them on Docker/Redis before claiming them.
- SQLite fallback is single-consumer with no visibility timeout; Redis pending entries after a crash would need `XAUTOCLAIM`.
- Invalid messages are counted, logged, and acked; add a dead-letter topic in production.
- Dashboard uses 3 s polling; SSE/WebSockets and retention/partitioning on `weather_observations` are next as volume grows.
- Add a faster-moving source (crypto prices) for livelier charts, TLS/SASL for Kafka, migrations, Prometheus/Grafana, and CI running Compose.
