-- ============================================================================
-- Migration 005 : equities (stocks) — separate table set.
--
-- Stocks use a 15-MINUTE base (not 1m) to keep the dataset small over long
-- history (from 2020). The 15m bars are sourced natively from Fyers
-- (fyers_backfill --resolution 15 --table-prefix stock_). Higher timeframes
-- (30m, 1h, 4h, daily) are derived from the 15m base. Timeframes below 15m are
-- intentionally not available for stocks.
--
-- Kept entirely separate from the index/option tables (candles_*) so the core
-- stays lean. Same column structure; stocks have real volume and no OI.
-- Idempotent.
-- ============================================================================

-- 1) Stock tables: 15m base + rollups. Clone candles_1m's columns.
DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY[
      'stock_candles_15m', 'stock_candles_30m', 'stock_candles_60m',
      'stock_candles_240m', 'stock_candles_1d'
    ] LOOP
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I (LIKE candles_1m INCLUDING DEFAULTS)', t);
    PERFORM create_hypertable(t, 'bucket_start', chunk_time_interval => INTERVAL '180 days', if_not_exists => TRUE);
    EXECUTE format('CREATE UNIQUE INDEX IF NOT EXISTS %I ON %I (instrument_id, bucket_start)', 'uq_' || t, t);
  END LOOP;
END $$;

-- 2) Refresh the stock rollups (30m/1h/4h/1d) from the 15m base.
--    Session-anchored to 09:15 IST; first/last/max/min/sum; UPSERT (idempotent).
CREATE OR REPLACE FUNCTION refresh_stock_rollups(p_from TIMESTAMPTZ, p_to TIMESTAMPTZ)
RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  v_origin CONSTANT TIMESTAMPTZ := TIMESTAMPTZ '2020-01-06 09:15:00+05:30';
  r RECORD;
BEGIN
  FOR r IN SELECT * FROM (VALUES
      ('stock_candles_30m',  INTERVAL '30 minutes'),
      ('stock_candles_60m',  INTERVAL '60 minutes'),
      ('stock_candles_240m', INTERVAL '240 minutes'),
      ('stock_candles_1d',   INTERVAL '1 day')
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
       FROM stock_candles_15m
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
