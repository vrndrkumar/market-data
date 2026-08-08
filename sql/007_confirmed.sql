-- ============================================================================
-- Migration 007 : per-minute Fyers "confirm" support.
-- A `confirmed` candle has been overwritten with Fyers History 1m (authoritative)
-- by the confirm service. The live tick projector must NOT overwrite these, so
-- the Fyers values persist. Idempotent.
-- ============================================================================
ALTER TABLE candles_1m ADD COLUMN IF NOT EXISTS confirmed BOOLEAN NOT NULL DEFAULT FALSE;
