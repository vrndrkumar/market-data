-- ============================================================================
-- Migration 004 : materialized higher-timeframe rollup tables + refresh.
--
-- candles_1m stays the source of truth. The commonly-queried timeframes are
-- PRECOMPUTED here so wide-range and "latest N" queries read a small table
-- instead of aggregating hundreds of thousands of 1-minute rows per request.
-- Arbitrary timeframes (2m, 3m, 45m, ...) still roll up on demand via
-- get_candles(); only the standard set below is materialized.
--
-- Idempotent. Buckets are session-anchored to 09:15 IST, identical to
-- get_candles(). OI is carried as the LAST value in the bucket (OI is a level).
-- ============================================================================

-- 1) Create the rollup hypertables, cloning candles_1m's columns + indexes.
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['candles_5m','candles_15m','candles_30m','candles_60m','candles_240m','candles_1d'] LOOP
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I (LIKE candles_1m INCLUDING DEFAULTS INCLUDING INDEXES)', t);
    PERFORM create_hypertable(t, 'bucket_start', chunk_time_interval => INTERVAL '90 days', if_not_exists => TRUE);
  END LOOP;
END $$;

-- 2) Refresh function: (re)build all rollup tables for buckets in [p_from, p_to)
--    from candles_1m. Used both for the live trailing refresh and the one-time
--    historical populate. UPSERT keyed on (instrument_id, bucket_start) => safe
--    to run repeatedly.
CREATE OR REPLACE FUNCTION refresh_rollups(p_from TIMESTAMPTZ, p_to TIMESTAMPTZ)
RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  v_origin CONSTANT TIMESTAMPTZ := TIMESTAMPTZ '2020-01-06 09:15:00+05:30';
  r RECORD;
BEGIN
  FOR r IN SELECT * FROM (VALUES
      ('candles_5m',   INTERVAL '5 minutes'),
      ('candles_15m',  INTERVAL '15 minutes'),
      ('candles_30m',  INTERVAL '30 minutes'),
      ('candles_60m',  INTERVAL '60 minutes'),
      ('candles_240m', INTERVAL '240 minutes'),
      ('candles_1d',   INTERVAL '1 day')
    ) AS t(tbl, iv)
  LOOP
    EXECUTE format(
      'INSERT INTO %I
         (instrument_id, bucket_start, open, high, low, close, volume, oi, tick_count, is_final, updated_at)
       SELECT instrument_id,
              time_bucket($1, bucket_start, $3) AS b,
              first(open,  bucket_start),
              max(high),
              min(low),
              last(close, bucket_start),
              sum(volume)::bigint,
              last(oi, bucket_start),
              sum(tick_count)::int,
              bool_and(is_final) AND (time_bucket($1, bucket_start, $3) + $1) <= now(),
              now()
       FROM candles_1m
       WHERE bucket_start >= $2 AND bucket_start < $4
       GROUP BY instrument_id, time_bucket($1, bucket_start, $3)
       ON CONFLICT (instrument_id, bucket_start) DO UPDATE SET
         open=EXCLUDED.open, high=EXCLUDED.high, low=EXCLUDED.low, close=EXCLUDED.close,
         volume=EXCLUDED.volume, oi=EXCLUDED.oi, tick_count=EXCLUDED.tick_count,
         is_final=EXCLUDED.is_final, updated_at=now()',
      r.tbl)
    USING r.iv, p_from, v_origin, p_to;
  END LOOP;
END;
$$;
