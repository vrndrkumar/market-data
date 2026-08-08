// Symbol master lookup via Redis.
//
// The tick publisher maintains a per-symbol "master" record at key
// MASTER_<SYMBOL> holding the broker-specific names, e.g.:
//   MASTER_NIFTY ->
//   {"displayName":"NIFTY",
//    "ANGELONE":{...},
//    "FYERS":{"symbol":"NSE:NIFTY50-INDEX","exchange":"NSE"}}
//
// So the correct Fyers symbol for one of our names is master.FYERS.symbol.
// This is the source of truth — we do NOT hand-build Fyers symbols.
//
// Uses a normal (command) Redis client; the ingestion feed's connection is
// subscribe-only and can't issue GET.
import Redis from 'ioredis';
import { config } from './config.js';
import { log } from './logger.js';

let client = null;
function redis() {
  if (!client) {
    client = new Redis({
      host: config.redis.host,
      port: config.redis.port,
      lazyConnect: false,
      connectTimeout: 3000,        // give up connecting after 3s
      maxRetriesPerRequest: 2,     // then reject the command (caller falls back)
      // NOTE: offline queue stays ENABLED (default) so commands issued before
      // the socket is ready wait for the connection instead of throwing.
      retryStrategy: (times) => Math.min(times * 200, 5000),
    });
    client.on('error', (e) => log.warn('master redis error', { err: e.message }));
  }
  return client;
}

// Read and parse MASTER_<symbol>. Returns the parsed object or null.
async function readMaster(symbol) {
  const key = `MASTER_${String(symbol || '').trim().toUpperCase()}`;
  let raw;
  try {
    raw = await redis().get(key);
  } catch (e) {
    log.warn('master lookup failed', { key, err: e.message });
    return null;
  }
  if (!raw) return null;
  try {
    let v = JSON.parse(raw);
    if (typeof v === 'string') v = JSON.parse(v); // tolerate double-encoded values
    return v;
  } catch {
    log.warn('master value not JSON', { key });
    return null;
  }
}

// Resolve one of our names to its Fyers symbol using the master record.
// Returns the Fyers symbol string, or null when there is no master key /
// no FYERS entry (caller then falls back to the raw input).
export async function fyersFromMaster(symbol) {
  const m = await readMaster(symbol);
  const sym = m && m.FYERS && m.FYERS.symbol;
  return sym || null;
}
