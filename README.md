# Skyline

## Results from a real run

| Item | Value |
| --- | --- |
| Date / window | 2026-12-17, 11:07:39 – 11:10:57 UTC (3 min 18 s polling) |
| Source | Open-Meteo live API, 8 cities per poll, every 3 s |
| Queue | SQLite plain queue (`.local/queue.db`), **not Kafka** |
| Database | PostgreSQL via `pgserver` 0.1.4 (Unix-socket DSN) |
| Dashboard | FastAPI + Uvicorn on port 3000, viewed in a browser |
| Docker Compose / Kafka / Redis | **Not run** (no Docker daemon) |

| Metric | Value |
| --- | --- |
| Producer cycles | 67 ok / 0 failed |
| Messages published | 536 (67 × 8 cities) |
| Consumer batches | 81 |
| Rows inserted / observations stored | 536 / 536 across 8 cities |
| Duplicates skipped | 1 (deliberate replay below) |
| Invalid messages dropped | 0 |
| Rows in last 15 minutes / series points | 536 / 67 |
| Producer fetch + publish ms | min 13, avg 34.9, max 559 (one slow upstream call) |
| Consumer batch processing ms | avg 7.78, min 3, max 21 across 81 batches |
| Latency (`produced_at` → committed) | median 31.36 ms, P95 53.39 ms |
| Queue after stop | 536 total, 0 pending |

![Skyline live dashboard](docs/dashboard.webp)

*Screenshot of the live run (`docs/dashboard.webp`).* Temperature lines are flat because Open-Meteo updates `current` about every 15 minutes; every 3-second poll still adds a snapshot at a new `fetched_at`.
