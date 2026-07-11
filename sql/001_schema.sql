-- ============================================================================
-- market-data : TimescaleDB schema
-- Symbol-agnostic candle engine for indices + option chains (NSE/BSE)
-- Run against the `vtrader` database (see apply.sh / README).
-- ============================================================================

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ----------------------------------------------------------------------------
-- Session constants
--   NSE/BSE regular session: 09:15 -> 15:30 IST.
--   All higher-timeframe candles are ANCHORED to 09:15 (session open), not to
--   the midnight clock, via time_bucket(..., origin). We use a fixed origin
--   timestamp whose local time is 09:15 IST.
-- ----------------------------------------------------------------------------
-- Origin used everywhere: 2020-01-06 09:15:00 IST  (== 03:45:00 UTC)
-- (Any date works; only the time-of-day matters for bucket alignment.)

-- ----------------------------------------------------------------------------
-- 1) Instrument registry (dimension). Auto-populated on first sight.
--    Nothing downstream branches on symbol; these are attributes only.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS instruments (
    instrument_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    symbol          TEXT        NOT NULL UNIQUE,      -- natural key, e.g. NIFTY_28JUL26_PE_24500 / INDEX_NIFTY
    instrument_type TEXT        NOT NULL,             -- 'INDEX' | 'OPTION'
    underlying      TEXT,                             -- NIFTY | BANKNIFTY | SENSEX
    expiry          DATE,                             -- options only
    option_type     TEXT,                             -- 'CE' | 'PE' (options only)
    strike          NUMERIC,                          -- options only
    display_name    TEXT,
    first_seen      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_instruments_underlying ON instruments (underlying, instrument_type);

-- ----------------------------------------------------------------------------
-- 2) Ticks = durable write-ahead log (source of truth).
--    ltp for OHLC; volume is the CUMULATIVE session volume from the feed
--    (NULL for indices). Per-candle volume is derived as a delta downstream.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ticks (
    instrument_id   BIGINT      NOT NULL REFERENCES instruments(instrument_id),
    ts              TIMESTAMPTZ NOT NULL,             -- from exchange_timestamp (epoch ms)
    ltp             DOUBLE PRECISION NOT NULL,
    cum_volume      BIGINT,                           -- cumulative daily volume (NULL for index)
    recv_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT create_hypertable('ticks', 'ts',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE);

-- Dedup key: identical (instrument, ts, ltp, volume) => same tick. Snapshot
-- repeats and post-crash replays collapse to a single row.
-- (coalesce keeps NULL-volume index ticks dedup-able.)
CREATE UNIQUE INDEX IF NOT EXISTS uq_ticks_dedup
    ON ticks (instrument_id, ts, ltp, (COALESCE(cum_volume, -1)));

CREATE INDEX IF NOT EXISTS idx_ticks_instrument_ts ON ticks (instrument_id, ts DESC);

-- ----------------------------------------------------------------------------
-- 3) candles_1m = materialized source of truth for candles.
--    ALL higher timeframes are rolled up from here on demand (see functions).
--    Idempotent: keyed on (instrument_id, bucket_start), written via UPSERT,
--    and fully re-derivable from `ticks`.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS candles_1m (
    instrument_id   BIGINT      NOT NULL REFERENCES instruments(instrument_id),
    bucket_start    TIMESTAMPTZ NOT NULL,             -- minute boundary (UTC internally)
    open            DOUBLE PRECISION NOT NULL,
    high            DOUBLE PRECISION NOT NULL,
    low             DOUBLE PRECISION NOT NULL,
    close           DOUBLE PRECISION NOT NULL,
    volume          BIGINT      NOT NULL DEFAULT 0,   -- per-candle (delta of cum_volume)
    oi              BIGINT,                            -- open interest (F&O only; NULL for live/index until enriched)
    tick_count      INTEGER     NOT NULL DEFAULT 0,
    is_final        BOOLEAN     NOT NULL DEFAULT FALSE,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT create_hypertable('candles_1m', 'bucket_start',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists       => TRUE);

CREATE UNIQUE INDEX IF NOT EXISTS uq_candles_1m
    ON candles_1m (instrument_id, bucket_start);

CREATE INDEX IF NOT EXISTS idx_candles_1m_instrument ON candles_1m (instrument_id, bucket_start DESC);

-- Ensure the `oi` column exists on pre-existing databases BEFORE 002 creates
-- get_candles() (which references it). Idempotent; no-op on fresh installs.
ALTER TABLE candles_1m ADD COLUMN IF NOT EXISTS oi BIGINT;

-- ----------------------------------------------------------------------------
-- 4) Compression + retention
--    Ticks: hot log, keep short. Candles: keep long, compress old chunks.
-- ----------------------------------------------------------------------------
ALTER TABLE ticks SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'instrument_id',
    timescaledb.compress_orderby   = 'ts DESC'
);

ALTER TABLE candles_1m SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'instrument_id',
    timescaledb.compress_orderby   = 'bucket_start DESC'
);

-- Compress tick chunks older than 1 day; drop raw ticks after 7 days
-- (candles_1m already carry everything needed for backtesting).
SELECT add_compression_policy('ticks', INTERVAL '1 day', if_not_exists => TRUE);
SELECT add_retention_policy('ticks', INTERVAL '7 days', if_not_exists => TRUE);

-- Compress candle chunks older than 14 days; keep candles effectively forever.
SELECT add_compression_policy('candles_1m', INTERVAL '14 days', if_not_exists => TRUE);
