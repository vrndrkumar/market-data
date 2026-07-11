-- ============================================================================
-- market-data : rollup functions
-- Any timeframe is derived from candles_1m at query time, session-anchored
-- to 09:15 IST. Rolling up ~375 one-minute rows/instrument/day is cheap, so
-- this serves live AND off-market requests for arbitrary timeframes with one
-- code path (1m is just p_tf = '1 minute').
-- ============================================================================

-- Fixed anchor: local time 09:15 IST. Only the time-of-day matters.
--   '2020-01-06 09:15:00+05:30'  ==  '2020-01-06 03:45:00+00'

-- Resolve a symbol to its instrument_id (NULL if unknown).
CREATE OR REPLACE FUNCTION resolve_instrument(p_symbol TEXT)
RETURNS BIGINT
LANGUAGE sql STABLE AS $$
    SELECT instrument_id FROM instruments WHERE symbol = p_symbol;
$$;

-- Core rollup. Returns candles for [p_from, p_to) at p_tf, ascending by time.
-- If p_limit is provided, returns the most recent p_limit buckets (still asc).
-- Dropped first because the return type changed over time (added `oi`);
-- CREATE OR REPLACE cannot change a function's return type.
DROP FUNCTION IF EXISTS get_candles(TEXT, INTERVAL, TIMESTAMPTZ, TIMESTAMPTZ, INTEGER);
CREATE OR REPLACE FUNCTION get_candles(
    p_symbol TEXT,
    p_tf     INTERVAL,
    p_from   TIMESTAMPTZ DEFAULT NULL,
    p_to     TIMESTAMPTZ DEFAULT NULL,
    p_limit  INTEGER     DEFAULT NULL
)
RETURNS TABLE (
    bucket_start TIMESTAMPTZ,
    open         DOUBLE PRECISION,
    high         DOUBLE PRECISION,
    low          DOUBLE PRECISION,
    close        DOUBLE PRECISION,
    volume       BIGINT,
    oi           BIGINT,
    tick_count   BIGINT,
    is_final     BOOLEAN
)
LANGUAGE plpgsql STABLE AS $$
DECLARE
    v_id     BIGINT := resolve_instrument(p_symbol);
    v_origin CONSTANT TIMESTAMPTZ := TIMESTAMPTZ '2020-01-06 09:15:00+05:30';
BEGIN
    IF v_id IS NULL THEN
        RETURN;  -- unknown symbol -> empty set
    END IF;

    RETURN QUERY
    WITH rolled AS (
        SELECT
            time_bucket(p_tf, c.bucket_start, v_origin)      AS b_start,
            first(c.open,  c.bucket_start)                   AS o,
            max(c.high)                                      AS h,
            min(c.low)                                       AS l,
            last(c.close, c.bucket_start)                    AS c_close,
            sum(c.volume)::BIGINT                            AS vol,
            last(c.oi, c.bucket_start)                       AS oi_last,  -- OI is a level: last in bucket
            sum(c.tick_count)::BIGINT                        AS ticks,
            bool_and(c.is_final)                             AS all_final
        FROM candles_1m c
        WHERE c.instrument_id = v_id
          AND (p_from IS NULL OR c.bucket_start >= p_from)
          AND (p_to   IS NULL OR c.bucket_start <  p_to)
        GROUP BY 1
    ),
    finalized AS (
        SELECT
            r.b_start,
            r.o, r.h, r.l, r.c_close, r.vol, r.oi_last, r.ticks,
            -- a higher-TF bucket is final only if every underlying 1m is final
            -- AND the bucket's own window has fully elapsed.
            (r.all_final AND (r.b_start + p_tf) <= now()) AS fin
        FROM rolled r
    ),
    limited AS (
        SELECT * FROM finalized f
        ORDER BY f.b_start DESC
        LIMIT p_limit          -- NULL limit => all rows
    )
    SELECT l.b_start, l.o, l.h, l.l, l.c_close, l.vol, l.oi_last, l.ticks, l.fin
    FROM limited l
    ORDER BY l.b_start ASC;
END;
$$;
