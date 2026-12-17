-- PostgreSQL schema for the live weather pipeline.
-- Every statement is idempotent so any process can call ensure_schema().

CREATE TABLE IF NOT EXISTS weather_observations (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL,
    city TEXT NOT NULL,
    country_code TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL,
    produced_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    temperature_c DOUBLE PRECISION NOT NULL,
    apparent_temperature_c DOUBLE PRECISION NOT NULL,
    relative_humidity_pct SMALLINT NOT NULL CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm DOUBLE PRECISION NOT NULL CHECK (precipitation_mm >= 0),
    wind_speed_kmh DOUBLE PRECISION NOT NULL CHECK (wind_speed_kmh >= 0),
    weather_code SMALLINT NOT NULL,
    condition TEXT NOT NULL,
    is_day BOOLEAN NOT NULL,
    source TEXT NOT NULL DEFAULT 'open-meteo',
    CONSTRAINT weather_observations_city_fetched_at_key UNIQUE (city, fetched_at)
);

CREATE INDEX IF NOT EXISTS idx_weather_observations_fetched_at
    ON weather_observations (fetched_at DESC);

CREATE INDEX IF NOT EXISTS idx_weather_observations_city_fetched_at
    ON weather_observations (city, fetched_at DESC);

-- One row per producer poll: fetch + publish outcome and timing.
CREATE TABLE IF NOT EXISTS ingest_runs (
    id BIGSERIAL PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    broker TEXT NOT NULL,
    records_fetched INTEGER NOT NULL CHECK (records_fetched >= 0),
    records_published INTEGER NOT NULL CHECK (records_published >= 0),
    duration_ms INTEGER NOT NULL CHECK (duration_ms >= 0),
    status TEXT NOT NULL CHECK (status IN ('ok', 'failed')),
    error TEXT
);

CREATE INDEX IF NOT EXISTS idx_ingest_runs_finished_at
    ON ingest_runs (finished_at DESC);

-- One row per non-empty consumer poll, including dedupe and invalid counts.
CREATE TABLE IF NOT EXISTS consumer_batches (
    id BIGSERIAL PRIMARY KEY,
    consumed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    broker TEXT NOT NULL,
    messages_received INTEGER NOT NULL CHECK (messages_received >= 0),
    rows_inserted INTEGER NOT NULL CHECK (rows_inserted >= 0),
    duplicates_skipped INTEGER NOT NULL CHECK (duplicates_skipped >= 0),
    invalid_skipped INTEGER NOT NULL CHECK (invalid_skipped >= 0),
    duration_ms INTEGER NOT NULL CHECK (duration_ms >= 0)
);

CREATE INDEX IF NOT EXISTS idx_consumer_batches_consumed_at
    ON consumer_batches (consumed_at DESC);
