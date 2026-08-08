-- ============================================================================
-- Migration 006 : manual data-fill service — job + per-symbol execution logs.
-- Gives durable execution history (days of runs), summaries, and the basis for
-- the invalid/incorrect-symbol report. Plain tables (small metadata, not ticks).
-- Idempotent.
-- ============================================================================

CREATE TABLE IF NOT EXISTS fill_jobs (
  id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at   TIMESTAMPTZ,
  finished_at  TIMESTAMPTZ,
  status       TEXT NOT NULL DEFAULT 'queued',  -- queued | running | completed | failed
  source       TEXT,                            -- 'api' | 'cli' | 'eod'
  params       JSONB NOT NULL,                  -- the fill request
  total        INTEGER NOT NULL DEFAULT 0,      -- target symbols
  success      INTEGER NOT NULL DEFAULT 0,      -- ran ok (incl. no_data)
  with_data    INTEGER NOT NULL DEFAULT 0,      -- returned candles
  no_data      INTEGER NOT NULL DEFAULT 0,      -- valid but empty
  invalid      INTEGER NOT NULL DEFAULT 0,      -- Fyers "invalid symbol"
  failed       INTEGER NOT NULL DEFAULT 0,      -- errors
  upserted     BIGINT  NOT NULL DEFAULT 0,      -- rows written
  summary      TEXT,
  error        TEXT
);
CREATE INDEX IF NOT EXISTS idx_fill_jobs_created ON fill_jobs (created_at DESC);

CREATE TABLE IF NOT EXISTS fill_symbol_log (
  id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job_id      BIGINT NOT NULL REFERENCES fill_jobs(id) ON DELETE CASCADE,
  ts          TIMESTAMPTZ NOT NULL DEFAULT now(),
  symbol      TEXT NOT NULL,     -- internal/stored symbol
  fy_symbol   TEXT,             -- Fyers symbol used
  status      TEXT NOT NULL,    -- ok | no_data | invalid | error
  downloaded  INTEGER NOT NULL DEFAULT 0,
  upserted    INTEGER NOT NULL DEFAULT 0,
  retries     INTEGER NOT NULL DEFAULT 0,
  error       TEXT
);
CREATE INDEX IF NOT EXISTS idx_fill_symbol_log_job    ON fill_symbol_log (job_id, status);
CREATE INDEX IF NOT EXISTS idx_fill_symbol_log_status ON fill_symbol_log (status, ts DESC);
