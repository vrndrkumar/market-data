// Index registry, sourced from the MySQL `index_mstr` table (the same master the
// rest of the platform uses). Provides two things:
//   1. resolveIndexSymbol(): map a user-facing index symbol OR name to our
//      internal stored symbol (INDEX_<symbol>), e.g. NIFTY -> INDEX_NIFTY,
//      BTC / BTCUSD -> INDEX_BTC. New rows in index_mstr work automatically.
//   2. isCryptoUnderlying(): whether an underlying trades 24x7 (exchange=DELTA,
//      e.g. BTC/ETH) so ingestion can bypass the NSE session/weekday gate.
//
// Loaded at process startup and refreshed periodically. If MySQL is briefly
// unavailable we keep the last-known map (or the built-in defaults), so the API
// and engine never hard-fail on a master read.
import mysql from 'mysql2/promise';
import { log } from './logger.js';

// Defaults act as a floor so things work even before/without a MySQL read.
const DEFAULT_ALIAS = new Map([
  ['NIFTY', 'INDEX_NIFTY'], ['BANKNIFTY', 'INDEX_BANKNIFTY'], ['SENSEX', 'INDEX_SENSEX'],
  ['FINNIFTY', 'INDEX_FINNIFTY'], ['MIDCPNIFTY', 'INDEX_MIDCPNIFTY'], ['BANKEX', 'INDEX_BANKEX'],
  ['INDIAVIX', 'INDEX_INDIAVIX'], ['BTC', 'INDEX_BTC'], ['BTCUSD', 'INDEX_BTC'],
]);
const DEFAULT_CRYPTO = new Set(
  String(process.env.CRYPTO_INDICES || 'BTC,ETH')
    .split(',').map((s) => s.trim().toUpperCase()).filter(Boolean),
);

let aliasMap = new Map(DEFAULT_ALIAS);
let cryptoSet = new Set(DEFAULT_CRYPTO);
let loaded = false;

function connect() {
  return mysql.createConnection({
    host: process.env.MYSQL_HOST || '127.0.0.1',
    port: Number(process.env.MYSQL_PORT || 3306),
    user: process.env.MYSQL_USER || 'root',
    password: process.env.MYSQL_PASSWORD || '',
    database: process.env.MYSQL_DB || 'knowingly_trade',
    connectTimeout: 5000,
  });
}

// (Re)load index_mstr. Never throws — on failure the previous map is kept.
export async function refreshIndexMaster() {
  let conn;
  try {
    conn = await connect();
    const [rows] = await conn.query('SELECT exchange, symbol_code, symbol_name FROM index_mstr');
    const m = new Map(DEFAULT_ALIAS);
    const c = new Set(DEFAULT_CRYPTO);
    for (const r of rows) {
      const sym = String(r.symbol_code || '').trim();
      if (!sym) continue;
      const U = sym.toUpperCase();
      const internal = `INDEX_${U}`;
      m.set(U, internal);                                   // e.g. BTC -> INDEX_BTC
      if (r.symbol_name) m.set(String(r.symbol_name).trim().toUpperCase(), internal); // BTCUSD -> INDEX_BTC
      if (String(r.exchange || '').trim().toUpperCase() === 'DELTA') c.add(U); // 24x7
    }
    aliasMap = m;
    cryptoSet = c;
    loaded = true;
    log.info('index master loaded', { indices: rows.length, crypto: [...c] });
  } catch (e) {
    log.warn('index master load failed; keeping current map', { err: e.message });
  } finally {
    if (conn) await conn.end().catch(() => {});
  }
}

// Start a periodic refresh (default every 10 min). Returns the timer.
export function startIndexMasterRefresh(ms = Number(process.env.INDEX_MASTER_REFRESH_MS || 600_000)) {
  return setInterval(() => refreshIndexMaster(), ms);
}

// User-facing index symbol/name -> internal stored symbol (INDEX_*), or null.
export function resolveIndexSymbol(input) {
  return aliasMap.get(String(input || '').trim().toUpperCase()) || null;
}

// Does this underlying (e.g. "BTC") trade 24x7 (crypto / DELTA exchange)?
export function isCryptoUnderlying(name) {
  return cryptoSet.has(String(name || '').trim().toUpperCase());
}

export function indexMasterLoaded() {
  return loaded;
}
