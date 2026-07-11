import { query } from './db.js';
import { log } from './logger.js';

// symbol -> instrument_id (hot cache; instruments are effectively immutable)
const cache = new Map();

const MONTHS = {
  JAN: 1, FEB: 2, MAR: 3, APR: 4, MAY: 5, JUN: 6,
  JUL: 7, AUG: 8, SEP: 9, OCT: 10, NOV: 11, DEC: 12,
};

// "28JUL26" -> "2026-07-28"
function parseExpiry(exp) {
  if (!exp) return null;
  const m = /^(\d{1,2})([A-Z]{3})(\d{2})$/.exec(String(exp).toUpperCase());
  if (!m) return null;
  const day = Number(m[1]);
  const mon = MONTHS[m[2]];
  const year = 2000 + Number(m[3]);
  if (!mon) return null;
  return `${year}-${String(mon).padStart(2, '0')}-${String(day).padStart(2, '0')}`;
}

// Normalize any inbound payload into a canonical instrument descriptor.
// Fully symbol-agnostic: works for INDEX_TICK_* and OPTION_CHAIN_* alike.
export function describeInstrument(payload) {
  if (payload.optionType || payload.strikePrice) {
    const symbol =
      payload.symbol ||
      `${payload.index}_${payload.expiry}_${payload.optionType}_${payload.strikePrice}`;
    return {
      symbol,
      instrument_type: 'OPTION',
      underlying: payload.index || null,
      expiry: parseExpiry(payload.expiry),
      option_type: payload.optionType || null,
      strike: payload.strikePrice != null ? Number(payload.strikePrice) : null,
      display_name: payload.displayName || symbol,
    };
  }
  // Index tick. Build a stable key independent of the human "symbol" field.
  const underlying = payload.index || payload.displayName || payload.symbol;
  return {
    symbol: `INDEX_${underlying}`,
    instrument_type: 'INDEX',
    underlying,
    expiry: null,
    option_type: null,
    strike: null,
    display_name: payload.displayName || underlying,
  };
}

// Return instrument_id for a descriptor, creating the registry row on first sight.
export async function getInstrumentId(desc) {
  const hit = cache.get(desc.symbol);
  if (hit) return hit;

  const { rows } = await query(
    `INSERT INTO instruments
        (symbol, instrument_type, underlying, expiry, option_type, strike, display_name)
     VALUES ($1,$2,$3,$4,$5,$6,$7)
     ON CONFLICT (symbol) DO UPDATE
        SET last_seen = now(),
            display_name = EXCLUDED.display_name
     RETURNING instrument_id`,
    [
      desc.symbol, desc.instrument_type, desc.underlying,
      desc.expiry, desc.option_type, desc.strike, desc.display_name,
    ],
  );
  const id = rows[0].instrument_id;
  cache.set(desc.symbol, id);
  if (cache.size % 500 === 0) log.info('instrument cache size', { size: cache.size });
  return id;
}

export function symbolToIdSync(symbol) {
  return cache.get(symbol) ?? null;
}
