-- ============================================================================
-- 008_option_chain.sql
-- Per-minute option-chain snapshots captured live from Fyers options-chain-v3
-- (greeks=1). Unlike candles_1m (OHLC built from ticks), these carry the
-- point-in-time values that cannot be reconstructed after the fact: greeks
-- (delta/gamma/theta/vega/iv), open interest + OI change, and bid/ask.
--
-- One row per option per minute. A companion table stores the underlying-level
-- snapshot (index spot, futures price, India VIX) per minute.
-- Kept long-term; old chunks are compressed.
-- ============================================================================

-- Per-option snapshot ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS option_chain_1m (
    instrument_id   BIGINT      NOT NULL REFERENCES instruments(instrument_id),
    bucket_start    TIMESTAMPTZ NOT NULL,             -- clock-aligned minute (UTC internally)
    ltp             DOUBLE PRECISION,                 -- last traded price
    bid             DOUBLE PRECISION,
    ask             DOUBLE PRECISION,
    oi              BIGINT,                            -- open interest
    prev_oi         BIGINT,                            -- previous day's OI
    oi_change       BIGINT,                            -- oi - prev_oi (as reported)
    volume          BIGINT,
    delta           DOUBLE PRECISION,
    gamma           DOUBLE PRECISION,
    theta           DOUBLE PRECISION,
    vega            DOUBLE PRECISION,
    iv              DOUBLE PRECISION,                  -- implied volatility (%)
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT create_hypertable('option_chain_1m', 'bucket_start',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists       => TRUE);

CREATE UNIQUE INDEX IF NOT EXISTS uq_option_chain_1m
    ON option_chain_1m (instrument_id, bucket_start);

CREATE INDEX IF NOT EXISTS idx_option_chain_1m_instrument
    ON option_chain_1m (instrument_id, bucket_start DESC);

-- Underlying-level snapshot (index spot / futures / India VIX) -----------------
CREATE TABLE IF NOT EXISTS option_chain_underlying_1m (
    underlying      TEXT        NOT NULL,             -- e.g. 'NIFTY'
    bucket_start    TIMESTAMPTZ NOT NULL,
    spot            DOUBLE PRECISION,                 -- index LTP
    fut_price       DOUBLE PRECISION,                 -- futures price (fp), if present
    india_vix       DOUBLE PRECISION,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

SELECT create_hypertable('option_chain_underlying_1m', 'bucket_start',
    chunk_time_interval => INTERVAL '30 days',
    if_not_exists       => TRUE);

CREATE UNIQUE INDEX IF NOT EXISTS uq_option_chain_underlying_1m
    ON option_chain_underlying_1m (underlying, bucket_start);

-- Compression (keep everything; compress old chunks) --------------------------
ALTER TABLE option_chain_1m SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'instrument_id',
    timescaledb.compress_orderby   = 'bucket_start DESC'
);
ALTER TABLE option_chain_underlying_1m SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'underlying',
    timescaledb.compress_orderby   = 'bucket_start DESC'
);

SELECT add_compression_policy('option_chain_1m',            INTERVAL '14 days', if_not_exists => TRUE);
SELECT add_compression_policy('option_chain_underlying_1m', INTERVAL '14 days', if_not_exists => TRUE);
