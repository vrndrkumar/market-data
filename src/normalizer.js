import { describeInstrument, getInstrumentId } from './instruments.js';
import { inSession } from './session.js';
import { config } from './config.js';
import { log } from './logger.js';

let dropped = 0;

// Turn a raw WS message into a normalized tick, or null if it should be ignored.
// A normalized tick: { instrumentId, symbol, ts:Date, ltp:number, cumVolume:number|null }
export async function normalize(msg) {
  if (!msg || msg.type !== 'data' || !msg.payload) return null;
  const p = msg.payload;

  const ltp = Number(p.ltp);
  const tsMs = Number(p.exchange_timestamp);

  // Reject structurally bad ticks (index bid/ask are legitimately 0, so we
  // only guard ltp and timestamp).
  if (!Number.isFinite(ltp) || ltp <= 0 || !Number.isFinite(tsMs) || tsMs <= 0) {
    if (++dropped % 1000 === 0) log.warn('dropped bad ticks', { count: dropped });
    return null;
  }

  const ts = new Date(tsMs);

  if (config.engine.dropOutsideSession && !inSession(ts)) return null;

  const desc = describeInstrument(p);
  const instrumentId = await getInstrumentId(desc);

  const cumVolume =
    p.volume != null && Number.isFinite(Number(p.volume)) ? Number(p.volume) : null;

  return { instrumentId, symbol: desc.symbol, ts, ltp, cumVolume };
}
