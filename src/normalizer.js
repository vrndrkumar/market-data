import { describeInstrument, getInstrumentId } from './instruments.js';
import { inSession } from './session.js';
import { isCryptoUnderlying } from './index_master.js';
import { config } from './config.js';
import { log } from './logger.js';

let dropped = 0;

// exchange_timestamp must be a plausible epoch-millis. Some feeds occasionally
// emit corrupt values (e.g. microseconds or garbage) that parse to absurd years
// like 58577, which Postgres rejects ("time zone displacement out of range") and
// which then poison the whole write batch. Bound it to a sane window.
const TS_MIN_MS = Date.UTC(2000, 0, 1);        // 2000-01-01
const TS_FUTURE_SLACK_MS = 2 * 24 * 60 * 60 * 1000; // allow 2 days of clock skew

// Different feeds send epoch timestamps in different units: NSE/BSE = ms
// (13 digits), but BTC comes in as microseconds (16 digits). Normalize any
// scale (seconds / ms / µs / ns) to milliseconds by magnitude. A valid current
// epoch-ms is ~1.7e12 (13 digits); >=1e13 means µs/ns (scale down), <1e11 means
// seconds or coarser (scale up). The result is still range-checked by the
// caller, so genuinely corrupt values are dropped rather than silently kept.
function toEpochMs(v) {
  let ms = Number(v);
  if (!Number.isFinite(ms) || ms <= 0) return NaN;
  while (ms >= 1e13) ms = Math.floor(ms / 1000); // µs/ns -> ms
  while (ms > 0 && ms < 1e11) ms *= 1000;         // seconds -> ms
  return ms;
}

// Turn a raw WS message into a normalized tick, or null if it should be ignored.
// A normalized tick: { instrumentId, symbol, ts:Date, ltp:number, cumVolume:number|null }
export async function normalize(msg) {
  if (!msg || msg.type !== 'data' || !msg.payload) return null;
  const p = msg.payload;

  const ltp = Number(p.ltp);
  const tsMs = toEpochMs(p.exchange_timestamp); // normalize seconds/µs/ns -> ms

  // Reject structurally bad ticks (index bid/ask are legitimately 0, so we
  // only guard ltp and timestamp). The timestamp must also fall in a sane
  // range — an out-of-range value would break the DB insert for the batch.
  const badTs = !Number.isFinite(tsMs) || tsMs < TS_MIN_MS || tsMs > Date.now() + TS_FUTURE_SLACK_MS;
  if (!Number.isFinite(ltp) || ltp <= 0 || badTs) {
    dropped++;
    // A bad timestamp is rare and worth naming precisely (which symbol, what
    // value, when) so the upstream feed owner can trace it.
    if (badTs) {
      log.warn('dropped tick: bad exchange_timestamp', {
        symbol: p.symbol ?? p.displayName ?? null,
        exchange_timestamp: p.exchange_timestamp,
        received_at: new Date().toISOString(),
      });
    } else if (dropped % 1000 === 0) {
      log.warn('dropped bad ticks', { count: dropped });
    }
    return null;
  }

  const ts = new Date(tsMs);

  // Crypto/DELTA underlyings (e.g. BTC) trade 24x7 — exempt them from the NSE
  // session + weekday gate. Everything else is bound to 09:15–15:40, weekdays.
  if (config.engine.dropOutsideSession && !isCryptoUnderlying(p.index) && !inSession(ts)) return null;

  const desc = describeInstrument(p);
  const instrumentId = await getInstrumentId(desc);

  const cumVolume =
    p.volume != null && Number.isFinite(Number(p.volume)) ? Number(p.volume) : null;

  return { instrumentId, symbol: desc.symbol, ts, ltp, cumVolume };
}
