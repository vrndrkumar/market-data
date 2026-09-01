import { query } from './db.js';
import { log } from './logger.js';

// Deterministic projection: candles_1m is a pure function of the tick log.
// Re-running over the same ticks yields identical rows (idempotent UPSERT keyed
// on instrument_id+bucket_start), so at-least-once processing == exactly-once.
// This single function powers BOTH steady-state updates and crash recovery.
//
// Volume per minute = sum of tick-to-tick deltas of cumulative session volume,
// with a reset guard (cum drops => new session baseline). Index ticks have no
// volume => 0. A backward read margin ensures the first bucket in the window
// still sees its predecessor tick for a correct delta.
const READ_MARGIN_MS = 5 * 60_000;

export class Projector {
  constructor() {
    this.lastRun = null;
  }

  // Recompute candles for buckets in [fromTs, toTs) and upsert them.
  // A bucket is marked final once its window has fully elapsed before
  // finalizeBeforeTs (a grace-adjusted "now").
  async recomputeRange(fromTs, toTs, finalizeBeforeTs) {
    const readFrom = new Date(fromTs.getTime() - READ_MARGIN_MS);
    const { rowCount } = await query(
      `
      WITH src AS (
        SELECT instrument_id, ts, ltp, cum_volume,
               time_bucket('1 minute', ts) AS b
        FROM ticks
        WHERE ts >= $4 AND ts < $2
      ),
      d AS (
        SELECT *,
               lag(cum_volume) OVER (PARTITION BY instrument_id ORDER BY ts) AS prev_cum
        FROM src
      ),
      d2 AS (
        SELECT instrument_id, ts, ltp, b,
          CASE
            WHEN cum_volume IS NULL OR prev_cum IS NULL THEN 0
            -- A decrease is an out-of-order / stale snapshot (the option feed
            -- delivers several updates per second, not strictly ordered), NOT a
            -- real reset — so ignore it. Adding the full cum_volume here inflated
            -- volume by orders of magnitude. True daily resets happen at session
            -- open, where prev_cum is NULL and vdelta is already 0.
            WHEN cum_volume < prev_cum THEN 0
            ELSE cum_volume - prev_cum
          END AS vdelta
        FROM d
      ),
      agg AS (
        SELECT instrument_id, b AS bucket_start,
               first(ltp, ts) AS open, max(ltp) AS high,
               min(ltp) AS low,  last(ltp, ts) AS close,
               sum(vdelta)::bigint AS volume, count(*)::int AS tick_count
        FROM d2
        WHERE b >= $1
        GROUP BY instrument_id, b
      )
      INSERT INTO candles_1m
        (instrument_id, bucket_start, open, high, low, close,
         volume, tick_count, is_final, updated_at)
      SELECT instrument_id, bucket_start, open, high, low, close,
             volume, tick_count,
             (bucket_start + INTERVAL '1 minute') <= $3 AS is_final,
             now()
      FROM agg
      ON CONFLICT (instrument_id, bucket_start) DO UPDATE SET
        open       = EXCLUDED.open,
        high       = EXCLUDED.high,
        low        = EXCLUDED.low,
        close      = EXCLUDED.close,
        volume     = EXCLUDED.volume,
        tick_count = EXCLUDED.tick_count,
        is_final   = EXCLUDED.is_final,
        updated_at = now()
      WHERE candles_1m.confirmed IS NOT TRUE
      `,
      [fromTs.toISOString(), toTs.toISOString(), finalizeBeforeTs.toISOString(), readFrom.toISOString()],
    );
    this.lastRun = new Date();
    return rowCount;
  }
}

// Start-of-session timestamp (IST) for a given instant, as a UTC Date.
export function sessionStart(now, startHHMM, tz) {
  const [h, m] = startHHMM.split(':').map(Number);
  // Get the calendar date in the session tz.
  const dParts = new Intl.DateTimeFormat('en-CA', {
    timeZone: tz, year: 'numeric', month: '2-digit', day: '2-digit',
  }).formatToParts(now);
  const y = dParts.find((p) => p.type === 'year').value;
  const mo = dParts.find((p) => p.type === 'month').value;
  const da = dParts.find((p) => p.type === 'day').value;
  // Build the session-open instant. IST is a fixed +05:30 offset (no DST).
  return new Date(`${y}-${mo}-${da}T${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}:00+05:30`);
}
