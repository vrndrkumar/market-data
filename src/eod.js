// End-of-day job (run after close, e.g. 15:45 IST).
// Candles are already built live during the session; this is a safety pass:
//   1) one authoritative full-session recompute from the tick log
//      (catches any late/last-second ticks and finalizes every candle),
//   2) an integrity report (per-symbol candle counts + OHLC anomaly check).
// Non-destructive: it never deletes ticks (retention policy handles that).
import { config } from './config.js';
import { log } from './logger.js';
import { pool, query } from './db.js';
import { Projector, sessionStart } from './projector.js';
import { isTradingDay } from './session.js';

async function main() {
  const now = new Date();

  // Non-trading day (weekend / mock-session day): nothing authoritative to
  // recompute. Skip cleanly unless explicitly forced (EOD_FORCE=1).
  const force = ['1', 'true', 'yes'].includes(String(process.env.EOD_FORCE || '').toLowerCase());
  if (!isTradingDay(now) && !force) {
    log.info('eod skipped: non-trading day', { date: now.toISOString() });
    await pool.end();
    process.exit(0);
  }

  const start = sessionStart(now, config.session.start, config.session.tz);

  // Full-session recompute; finalizeBefore = now => every elapsed bucket final.
  const projector = new Projector();
  const buckets = await projector.recomputeRange(start, now, now);
  log.info('eod recompute done', { buckets, session_start: start.toISOString() });

  // Integrity: totals + any candle whose OHLC is internally inconsistent.
  const { rows: agg } = await query(
    `SELECT count(*)::int                                            AS total_candles,
            count(DISTINCT instrument_id)::int                       AS instruments,
            count(*) FILTER (WHERE high < low
                               OR open  > high OR open  < low
                               OR close > high OR close < low)::int  AS anomalies,
            count(*) FILTER (WHERE NOT is_final)::int                AS not_final
       FROM candles_1m
      WHERE bucket_start >= $1 AND bucket_start < $2`,
    [start.toISOString(), now.toISOString()],
  );

  // Per-underlying breakdown for a quick eyeball.
  const { rows: byU } = await query(
    `SELECT i.underlying,
            i.instrument_type,
            count(DISTINCT c.instrument_id)::int AS symbols,
            count(*)::int                        AS candles
       FROM candles_1m c
       JOIN instruments i USING (instrument_id)
      WHERE c.bucket_start >= $1 AND c.bucket_start < $2
      GROUP BY 1, 2
      ORDER BY 1, 2`,
    [start.toISOString(), now.toISOString()],
  );

  log.info('eod integrity', agg[0]);
  for (const r of byU) log.info('eod breakdown', r);

  if (agg[0].anomalies > 0) {
    log.error('eod anomalies detected', { anomalies: agg[0].anomalies });
  }

  await pool.end();
  process.exit(agg[0].anomalies > 0 ? 1 : 0);
}

main().catch((e) => {
  log.error('eod fatal', { err: e.message });
  process.exit(1);
});
