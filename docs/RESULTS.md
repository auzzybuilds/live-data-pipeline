# Skyline - Run results (2026-12-17)

Real run window: **11:07:39 - 11:10:57 UTC** (3 min 18 s), poll every 3 s.
Source: Open-Meteo live API, 8 cities per request. Queue: SQLite plain queue (`.local/queue.db`), **not Kafka**. Database: PostgreSQL via `pgserver` 0.1.4 (Unix-socket DSN). Dashboard: FastAPI + Uvicorn on port 3000, viewed in a browser.

**Not run in this environment:** Docker Compose, Apache Kafka, Redis Streams, standalone PostgreSQL (no Docker daemon or system Postgres).

## Pipeline metrics

From `/api/overview` and the database after the run:

| Metric | Value |
| --- | --- |
| Producer cycles | 67 ok / 0 failed |
| Messages published | 536 (67 cycles x 8 cities) |
| Consumer batches | 81 |
| Rows inserted | 536 |
| Observations stored | 536 across 8 cities |
| Duplicate messages skipped | 1 (replay below) |
| Invalid messages dropped | 0 |
| Rows in last 15 minutes | 536 |
| Temperature series points | 67 |
| Producer fetch + publish duration | min 13 ms, avg 34.9 ms, max 559 ms (one slow upstream call) |
| Consumer batch processing time | min 3 ms, avg 7.78 ms, max 21 ms across 81 batches |
| End-to-end latency (`produced_at` -> committed) | median 31.36 ms, P95 53.39 ms |
| Queue state after stop | 536 total, 0 pending (all acknowledged) |

## Latest snapshot

All rows had `observed_at` 11:00:00 UTC and `fetched_at` 11:10:57.938 UTC.

| City | Temp | Feels | Condition | Wind | Humidity |
| --- | ---: | ---: | --- | ---: | ---: |
| Lagos (NG) | 30.9 deg C | 38.0 deg C | Clear sky | 1.9 km/h | 68% |
| Cape Town (ZA) | 26.0 deg C | 26.8 deg C | Overcast | 18.9 km/h | 57% |
| Sydney (AU) | 23.2 deg C | 25.9 deg C | Partly cloudy | 10.7 km/h | 86% |
| Sao Paulo (BR) | 19.8 deg C | 21.8 deg C | Rain showers (0.38 mm) | 8.9 km/h | 94% |
| London (GB) | 7.9 deg C | 5.4 deg C | Partly cloudy | 10.1 km/h | 88% |
| Tokyo (JP) | 4.9 deg C | 3.2 deg C | Clear sky | 2.9 km/h | 98% |
| Reykjavik (IS) | 1.2 deg C | -5.5 deg C | Clear sky | 28.4 km/h | 72% |
| New York (US) | 0.3 deg C | -4.1 deg C | Clear sky | 12.1 km/h | 77% |

Temperature lines in the chart snapshot (`docs/dashboard.svg`) are flat because Open-Meteo updates `current` about every 15 minutes; each 3-second poll still adds a new snapshot row at a new `fetched_at`.

## Replay check

After the run, 536 messages were queued and 0 remained pending. Replaying message 1 logged 1 received, 0 inserted, 1 duplicate, 0 invalid, 6 ms; row count stayed 536, consumed count 537, duplicates skipped 1.
