-- ============================================================================
-- Migration 003 : add Open Interest (OI) support to existing databases.
-- Idempotent. Safe to run repeatedly. Applied after 001/002 by `npm run migrate`.
--
-- OI comes only from the Fyers History API (oi_flag=1) for F&O contracts. The
-- live tick feed carries no OI, so live candles have oi = NULL until an EOD
-- enrichment pass fills it (see scripts/enrich_oi.js).
-- ============================================================================

ALTER TABLE candles_1m ADD COLUMN IF NOT EXISTS oi BIGINT;
