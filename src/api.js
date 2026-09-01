import Fastify from 'fastify';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { config } from './config.js';
import { log } from './logger.js';
import { pool, query } from './db.js';
import { tfToInterval, tfToTable, tfToStockTable } from './timeframe.js';
import { compute, canonicalName, INDICATORS } from './indicators.js';
import { symbolSearch } from './symbol_search.js';
import { fetchQuotes } from './fyers_client.js';
import { fyersFromMaster } from './master.js';
import { refreshIndexMaster, startIndexMasterRefresh, resolveIndexSymbol } from './index_master.js';

const app = Fastify({ logger: false, bodyLimit: 1_048_576 });
const FILL_WORKER = join(dirname(fileURLToPath(import.meta.url)), '..', 'scripts', 'fill_worker.js');
const FILL_API_KEY = process.env.FILL_API_KEY || ''; // if set, required for POST /fill

// CORS — allow any origin (read-only public candle data), and answer the
// browser's preflight OPTIONS request. Runs before routing so OPTIONS never
// 404s.
app.addHook('onRequest', (req, reply, done) => {
  reply.header('Access-Control-Allow-Origin', '*');
  reply.header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  reply.header('Access-Control-Allow-Headers', '*');
  if (req.method === 'OPTIONS') {
    reply.code(204).send();
    return;
  }
  done();
});

// Bare index names/names -> stored symbols, sourced from the MySQL index_mstr
// table (see index_master.js). Anything not a known index (e.g. option symbols)
// is passed through unchanged.
const resolveSymbol = (s) => resolveIndexSymbol(s) || s;

// Legacy `frequency` (Fyers-style) -> new tf token. Digits => minutes.
// NOTE: '1M' (capital M) is MONTHLY per Fyers; '1m'/'1' is 1-minute.
function frequencyToTf(freq) {
  if (freq === undefined || freq === null || freq === '') return '1m';
  const raw = String(freq).trim();
  if (raw === '1M' || raw === 'M') return '1mo'; // monthly (case-sensitive)
  const s = raw.toLowerCase();
  if (['d', '1d', 'day', 'daily'].includes(s)) return 'daily';
  if (['w', '1w', 'week', 'weekly'].includes(s)) return '1w';
  if (['mo', '1mo', 'month', 'monthly'].includes(s)) return '1mo';
  if (/^\d+$/.test(s)) return `${s}m`;
  return s;
}

// Weekly / monthly bucketing unit for a tf token, or null. ('1M'/'M' = monthly;
// '1m' = minute — case matters.)
function weeklyMonthlyUnit(tf) {
  const raw = String(tf || '').trim();
  if (raw === '1M' || raw === 'M') return 'month';
  const s = raw.toLowerCase();
  if (['1w', 'w', 'week', 'weekly'].includes(s)) return 'week';
  if (['1mo', 'mo', 'month', 'monthly'].includes(s)) return 'month';
  return null;
}

// Roll weekly/monthly candles up from the DAILY table on demand (daily is small,
// so this is fast and always current). Weeks start Monday; months on the 1st.
async function rollupFromDaily(dailyTable, unit, instrumentId, fromIso, toIso, limit) {
  const { rows } = await query(
    `SELECT bucket_start, open, high, low, close, volume, oi, tick_count, is_final FROM (
       SELECT date_trunc($5, c.bucket_start)   AS bucket_start,
              first(c.open,  c.bucket_start)   AS open,
              max(c.high)                      AS high,
              min(c.low)                       AS low,
              last(c.close, c.bucket_start)    AS close,
              sum(c.volume)::bigint            AS volume,
              last(c.oi, c.bucket_start)       AS oi,
              sum(c.tick_count)::int           AS tick_count,
              bool_and(c.is_final)             AS is_final
       FROM ${dailyTable} c
       WHERE c.instrument_id = $1
         AND ($2::timestamptz IS NULL OR c.bucket_start >= $2)
         AND ($3::timestamptz IS NULL OR c.bucket_start <  $3)
       GROUP BY date_trunc($5, c.bucket_start)
       ORDER BY 1 DESC
       LIMIT $4
     ) s ORDER BY bucket_start ASC`,
    [instrumentId, fromIso, toIso, limit, unit],
  );
  return rows;
}

// Read a materialized candle table directly by instrument_id (indexed range /
// latest-N scan).
async function readTable(table, instrumentId, fromIso, toIso, limit) {
  const { rows } = await query(
    `SELECT bucket_start, open, high, low, close, volume, oi, tick_count, is_final FROM (
       SELECT c.bucket_start, c.open, c.high, c.low, c.close, c.volume, c.oi, c.tick_count, c.is_final
       FROM ${table} c
       WHERE c.instrument_id = $1
         AND ($2::timestamptz IS NULL OR c.bucket_start >= $2)
         AND ($3::timestamptz IS NULL OR c.bucket_start <  $3)
       ORDER BY c.bucket_start DESC
       LIMIT $4
     ) s ORDER BY bucket_start ASC`,
    [instrumentId, fromIso, toIso, limit],
  );
  return rows;
}

// Core fetch shared by both endpoints. Returns candle rows (asc by time),
// [] for an unknown symbol / a timeframe with no stock data, or null if the
// timeframe token itself is invalid.
async function fetchCandles(symbol, tf, fromIso, toIso, limit) {
  const inst = await query(
    'SELECT instrument_id, instrument_type FROM instruments WHERE symbol = $1',
    [symbol],
  );
  if (!inst.rows.length) return []; // unknown symbol
  const { instrument_id, instrument_type } = inst.rows[0];
  const isEquity = instrument_type === 'EQUITY';

  // Weekly / monthly: rolled up on demand from the daily table (works for all
  // instrument types). Stocks use their own daily table.
  const wm = weeklyMonthlyUnit(tf);
  if (wm) {
    const dailyTable = isEquity ? 'stock_candles_1d' : 'candles_1d';
    return rollupFromDaily(dailyTable, wm, instrument_id, fromIso, toIso, limit);
  }

  // Equities live in their own tables with a 15-minute base.
  if (isEquity) {
    const table = tfToStockTable(tf);
    if (!table) return []; // stocks only have >= 15m; sub-15m => no data
    return readTable(table, instrument_id, fromIso, toIso, limit);
  }

  // Indices / options: precomputed table for standard TFs, else on-demand 1m rollup.
  const table = tfToTable(tf);
  if (table) return readTable(table, instrument_id, fromIso, toIso, limit);
  const interval = tfToInterval(tf);
  if (!interval) return null;
  const { rows } = await query(
    `SELECT bucket_start, open, high, low, close, volume, oi, tick_count, is_final
       FROM get_candles($1, $2::interval, $3, $4, $5)`,
    [symbol, interval, fromIso, toIso, limit],
  );
  return rows;
}

function parseLimit(v) {
  if (v === undefined) return { limit: null };
  const n = Number(v);
  if (!Number.isInteger(n) || n <= 0 || n > 50_000) return { error: 'limit must be 1..50000' };
  return { limit: n };
}

app.get('/health', async () => {
  await pool.query('SELECT 1');
  return { ok: true, ts: new Date().toISOString() };
});

// List known instruments.
app.get('/symbols', async (req) => {
  const { underlying, type } = req.query;
  const { rows } = await query(
    `SELECT symbol, instrument_type, underlying, expiry, option_type, strike, display_name
       FROM instruments
      WHERE ($1::text IS NULL OR underlying = $1)
        AND ($2::text IS NULL OR instrument_type = $2)
      ORDER BY underlying, expiry NULLS FIRST, strike, option_type`,
    [underlying || null, type || null],
  );
  return { count: rows.length, symbols: rows };
});

// -------- Typeahead symbol search (single endpoint) ----------------------
// Fast, in-memory ranked search for autocomplete. Called on every keypress.
//   /data/search?q=nifty
//   /data/search?q=nifty%20index&limit=10
//   /data/search?q=n&type=INDEX          (optional type / underlying filters)
app.get('/data/search', async (req, reply) => {
  const q = req.query.q ?? req.query.query ?? req.query.search ?? req.query.symbol;
  if (q === undefined || q === null || String(q).trim() === '') {
    return { query: '', count: 0, results: [] };
  }
  if (!symbolSearch.ready) return reply.code(503).send({ error: 'search index warming up, retry shortly' });
  const results = symbolSearch.search(q, {
    limit: req.query.limit,
    type: req.query.type || null,
    underlying: req.query.underlying || null,
  });
  return { query: String(q), count: results.length, results };
});

// -------- Option expiries for an underlying ------------------------------
// Returns the distinct option expiries for an index that are on/after a given
// date — used by the simulator to populate its expiry picker instead of
// hardcoding. `date` is the as-of / simulation date (defaults to today IST).
//
//   /data/expiries?symbol=NIFTY&date=2026-08-19
//   /data/expiries?index=SENSEX&from=2026-08-19   (index/from are accepted too)
app.get('/data/expiries', async (req, reply) => {
  const raw = req.query.symbol ?? req.query.index ?? req.query.underlying;
  if (!raw) return reply.code(400).send({ error: 'symbol (index) is required' });
  // Options are keyed by the bare underlying (NIFTY, SENSEX, …); strip any
  // INDEX_ prefix and uppercase so NIFTY / INDEX_NIFTY / nifty all work.
  let und = String(raw).trim().toUpperCase();
  if (und.startsWith('INDEX_')) und = und.slice(6);

  const istToday = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit',
  }).format(new Date());
  const date = req.query.date ?? req.query.from ?? istToday;
  if (!/^\d{4}-\d{2}-\d{2}$/.test(String(date))) {
    return reply.code(400).send({ error: 'date must be yyyy-mm-dd' });
  }

  const { rows } = await query(
    `SELECT DISTINCT expiry
       FROM instruments
      WHERE underlying = $1
        AND instrument_type = 'OPTION'
        AND expiry >= $2::date
      ORDER BY expiry`,
    [und, date],
  );

  // Each expiry: ISO date + the token used in option symbols (e.g. 20AUG26)
  // + a display label, so the client can render it and build symbols like
  // NIFTY_20AUG26_CE_25050 without reformatting.
  const MON = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'];
  const expiries = rows.map((r) => {
    const [y, m, d] = String(r.expiry).split('-');
    const mon = MON[Number(m) - 1];
    return { date: r.expiry, token: `${d}${mon}${y.slice(2)}`, label: `${d} ${mon}` };
  });
  return { symbol: und, from: String(date), count: expiries.length, expiries };
});

// -------- Option-chain snapshot (as-of a date+time) ----------------------
// The whole chain for an index+expiry at a point in time — one call instead of
// N per-strike candle calls. Served primarily from the per-minute snapshot table
// option_chain_1m (has greeks, OI, OI-change, bid/ask); for instants before that
// capture began it falls back to candles_1m (ltp/oi only). Also returns index
// spot, India VIX and the ATM strike. Used by the simulator's option-chain grid.
//
//   /data/option-chain?symbol=NIFTY&expiry=2026-08-25&date=2026-08-19&time=09:15
// (date defaults to today IST, time defaults to 15:30)
app.get('/data/option-chain', async (req, reply) => {
  const raw = req.query.symbol ?? req.query.index ?? req.query.underlying;
  if (!raw) return reply.code(400).send({ error: 'symbol (index) is required' });
  let und = String(raw).trim().toUpperCase();
  if (und.startsWith('INDEX_')) und = und.slice(6);

  const expiry = req.query.expiry;
  if (!expiry || !/^\d{4}-\d{2}-\d{2}$/.test(String(expiry))) {
    return reply.code(400).send({ error: 'expiry (yyyy-mm-dd) is required' });
  }
  const istToday = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit',
  }).format(new Date());
  const date = req.query.date ?? istToday;
  const time = req.query.time ?? '15:30';
  if (!/^\d{4}-\d{2}-\d{2}$/.test(String(date)) || !/^\d{2}:\d{2}$/.test(String(time))) {
    return reply.code(400).send({ error: 'date must be yyyy-mm-dd and time HH:MM' });
  }
  const atDate = new Date(`${date}T${time}:00+05:30`);
  if (isNaN(atDate)) return reply.code(400).send({ error: 'invalid date/time' });
  const atIso = atDate.toISOString();

  // 1) Prefer the rich per-minute chain snapshot (greeks/OI/bid-ask).
  const { rows: snap } = await query(
    `SELECT DISTINCT ON (i.instrument_id)
            i.symbol, i.strike, i.option_type,
            oc.ltp, oc.bid, oc.ask, oc.oi, oc.oi_change, oc.prev_oi, oc.volume,
            oc.delta, oc.gamma, oc.theta, oc.vega, oc.iv, oc.bucket_start AS at
       FROM instruments i
       JOIN option_chain_1m oc
         ON oc.instrument_id = i.instrument_id AND oc.bucket_start <= $3::timestamptz
      WHERE i.underlying = $1 AND i.instrument_type = 'OPTION' AND i.expiry = $2::date
      ORDER BY i.instrument_id, oc.bucket_start DESC`,
    [und, expiry, atIso],
  );

  let rows = snap;
  let source = 'chain_snapshot';
  let spot = null;
  let vix = null;

  if (snap.length) {
    const { rows: u } = await query(
      `SELECT spot, india_vix FROM option_chain_underlying_1m
        WHERE underlying = $1 AND bucket_start <= $2::timestamptz
        ORDER BY bucket_start DESC LIMIT 1`,
      [und, atIso],
    );
    if (u.length) { spot = u[0].spot != null ? Number(u[0].spot) : null; vix = u[0].india_vix != null ? Number(u[0].india_vix) : null; }
  } else {
    // 2) Fallback: OHLC candles (no greeks/bid-ask) for pre-capture instants.
    source = 'candles_fallback';
    const { rows: fb } = await query(
      `SELECT DISTINCT ON (i.instrument_id)
              i.symbol, i.strike, i.option_type,
              c.close AS ltp, c.oi, c.volume, c.bucket_start AS at
         FROM instruments i
         JOIN candles_1m c
           ON c.instrument_id = i.instrument_id AND c.bucket_start <= $3::timestamptz
        WHERE i.underlying = $1 AND i.instrument_type = 'OPTION' AND i.expiry = $2::date
        ORDER BY i.instrument_id, c.bucket_start DESC`,
      [und, expiry, atIso],
    );
    rows = fb;
    const { rows: spotRows } = await query(
      `SELECT c.close FROM candles_1m c JOIN instruments i USING (instrument_id)
        WHERE i.symbol = $1 AND c.bucket_start <= $2::timestamptz
        ORDER BY c.bucket_start DESC LIMIT 1`,
      [`INDEX_${und}`, atIso],
    );
    spot = spotRows.length ? Number(spotRows[0].close) : null;
  }

  // Format a timestamp as IST "YYYY-MM-DD HH:MM" for human/UI use.
  const istStr = (d) => (d == null ? null : new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', hour12: false,
  }).format(new Date(d)).replace(',', ''));

  // Pivot CE/PE onto one row per strike. `at` = UTC ISO (snapshot time),
  // `at_ist` = same instant in IST for readability.
  const leg = (r) => (source === 'chain_snapshot'
    ? { symbol: r.symbol, ltp: r.ltp, bid: r.bid, ask: r.ask, oi: r.oi, oi_change: r.oi_change, prev_oi: r.prev_oi, volume: r.volume, delta: r.delta, gamma: r.gamma, theta: r.theta, vega: r.vega, iv: r.iv, at: r.at, at_ist: istStr(r.at) }
    : { symbol: r.symbol, ltp: r.ltp, oi: r.oi, volume: r.volume, at: r.at, at_ist: istStr(r.at) });
  const byStrike = new Map();
  for (const r of rows) {
    const k = Number(r.strike);
    if (!byStrike.has(k)) byStrike.set(k, { strike: k, call: null, put: null });
    if (r.option_type === 'CE') byStrike.get(k).call = leg(r);
    else if (r.option_type === 'PE') byStrike.get(k).put = leg(r);
  }
  const chain = [...byStrike.values()].sort((a, b) => a.strike - b.strike);

  // ATM = strike closest to spot.
  let atm = null;
  if (spot != null && chain.length) {
    atm = chain.reduce((best, c) =>
      Math.abs(c.strike - spot) < Math.abs(best - spot) ? c.strike : best, chain[0].strike);
  }

  return { symbol: und, expiry: String(expiry), at: atIso, at_ist: istStr(atDate), source, spot, india_vix: vix, atm, count: chain.length, chain };
});

// -------- New-format endpoint --------------------------------------------
//   /candles?symbol=NIFTY_28JUL26_PE_24500&tf=5m&from=ISO&to=ISO&limit=500
//   /candles?symbol=NIFTY&tf=15m&limit=200      (bare index names accepted)
app.get('/candles', async (req, reply) => {
  const tf = req.query.tf || '1m';
  if (!req.query.symbol) return reply.code(400).send({ error: 'symbol is required' });
  const symbol = resolveSymbol(req.query.symbol);

  const from = req.query.from ? new Date(req.query.from) : null;
  const to = req.query.to ? new Date(req.query.to) : null;
  if ((from && isNaN(from)) || (to && isNaN(to))) {
    return reply.code(400).send({ error: 'invalid from/to (use ISO 8601)' });
  }
  const lim = parseLimit(req.query.limit);
  if (lim.error) return reply.code(400).send({ error: lim.error });

  const rows = await fetchCandles(symbol, tf, from?.toISOString() ?? null, to?.toISOString() ?? null, lim.limit);
  if (rows === null) return reply.code(400).send({ error: `invalid tf: ${tf}` });

  return {
    symbol,
    tf,
    count: rows.length,
    candles: rows.map((r) => ({
      t: r.bucket_start,
      o: r.open, h: r.high, l: r.low, c: r.close,
      v: r.volume, oi: r.oi, n: r.tick_count, final: r.is_final,
    })),
  };
});

// Parse a legacy from/to bound. Supports two forms:
//   * date only  "yyyy-mm-dd"        -> UNCHANGED legacy behavior: from = day
//     start (UTC midnight), to = start of the NEXT day (so the whole `to` day is
//     included).
//   * date+time  "yyyy-mm-dd HH:MM[:SS]" (also accepts a 'T' separator) ->
//     interpreted in IST (Asia/Kolkata) unless it already carries a Z/offset.
//     Both ends are INCLUSIVE: `from` and `to` name real bars and both are
//     returned. e.g. from=10:35 to=11:35 returns 10:35..11:35 (61 one-minute
//     bars), matching the intuitive reading and the whole-day-inclusive
//     behavior of the date-only form.
// Returns { iso, timed } (iso may be null when absent; timed=true for the
// date+time form) or { error:true }.
function legacyBound(v, isTo) {
  if (v === undefined || v === null || String(v).trim() === '') return { iso: null, timed: false };
  const s = String(v).trim();
  if (/^\d{4}-\d{2}-\d{2}$/.test(s)) {
    const base = new Date(`${s}T00:00:00Z`);
    if (isNaN(base)) return { error: true };
    const d = isTo ? new Date(base.getTime() + 86_400_000) : base; // whole-day inclusive (legacy)
    return { iso: d.toISOString(), timed: false };
  }
  let str = s.replace(' ', 'T');
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}/.test(str)) return { error: true };
  const hasTz = /[zZ]$|[+-]\d{2}:?\d{2}$/.test(str);
  if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(str)) str += ':00'; // add seconds
  if (!hasTz) str += '+05:30'; // bare time = IST market time
  const d = new Date(str);
  if (isNaN(d)) return { error: true };
  return { iso: d.toISOString(), timed: true };
}

// -------- Legacy-compatible endpoint -------------------------------------
// Matches the old API's request params and response shape so existing algos
// work unchanged. `userId` / `brokerName` are accepted and ignored.
//   /data/candle?symbol=NIFTY&from=2026-05-21&to=2026-05-31&frequency=15
//   /data/candle?symbol=NIFTY&from=2026-05-21 10:35&to=2026-05-21 11:35&frequency=5
// Response: { "candles": [ { time(epoch s), open, high, low, close, volume, oi } ] }
app.get('/data/candle', async (req, reply) => {
  if (!req.query.symbol) return reply.code(400).send({ error: 'symbol is required' });
  const symbol = resolveSymbol(req.query.symbol);
  const tf = frequencyToTf(req.query.frequency);

  // Accept date-only (legacy, whole-day) OR date+time (IST) for from/to.
  const fromB = legacyBound(req.query.from, false);
  const toB = legacyBound(req.query.to, true);
  if (fromB.error || toB.error) {
    return reply.code(400).send({ error: 'invalid from/to (use "yyyy-mm-dd" or "yyyy-mm-dd HH:MM", IST)' });
  }
  const fromIso = fromB.iso;
  // The query is half-open (bucket_start < toIso). For a date+time `to` we want
  // it INCLUSIVE of the bar at `to`; bar timestamps are whole seconds, so
  // adding 1s makes `< to+1s` behave exactly as `<= to` (no bar-alignment edge
  // cases). Date-only `to` is already whole-day inclusive via its +1 day.
  const toIso =
    toB.timed && toB.iso
      ? new Date(new Date(toB.iso).getTime() + 1000).toISOString()
      : toB.iso;
  const lim = parseLimit(req.query.limit);
  if (lim.error) return reply.code(400).send({ error: lim.error });

  const rows = await fetchCandles(symbol, tf, fromIso, toIso, lim.limit);
  if (rows === null) return reply.code(400).send({ error: `invalid frequency: ${req.query.frequency}` });

  return {
    candles: rows.map((r) => ({
      // legacy fields (unchanged names/format)
      time: Math.floor(new Date(r.bucket_start).getTime() / 1000), // epoch seconds
      open: r.open,
      high: r.high,
      low: r.low,
      close: r.close,
      volume: r.volume,
      // new additive fields
      oi: r.oi, // open interest (F&O)
      n: r.tick_count, // ticks that built the candle (0 = from history, >0 = live)
      final: r.is_final, // true = closed candle, false = still forming (live)
    })),
  };
});

// -------- Live quotes (proxied from Fyers) -------------------------------
// Real-time snapshot quotes straight from Fyers. Symbols are resolved to Fyers
// names via the Redis symbol master (MASTER_<SYMBOL>.FYERS.symbol); if there is
// no master entry the input is sent to Fyers as-is. Comma-separated.
//
// The response keeps Fyers' shape ({ s, code, d:[...] }) but each `d[]` entry's
// `n` is set back to the ORIGINAL name the caller sent; the Fyers name is added
// alongside as `fyers_symbol`.
//
//   /data/quotes?symbols=NIFTY                 (MASTER_NIFTY -> NSE:NIFTY50-INDEX)
//   /data/quotes?symbols=NIFTY,SBIN-EQ
app.get('/data/quotes', async (req, reply) => {
  const raw = req.query.symbols ?? req.query.symbol;
  if (!raw) return reply.code(400).send({ error: 'symbols is required (comma-separated)' });
  const inputs = String(raw).split(',').map((s) => s.trim()).filter(Boolean);
  if (!inputs.length) return reply.code(400).send({ error: 'no symbols provided' });

  // Resolve each input via the Redis master. On a miss, fall back to the raw
  // input prefixed with the default exchange (NSE:) unless it already carries
  // an exchange prefix (e.g. "BSE:...").
  const mapping = await Promise.all(
    inputs.map(async (input) => {
      const fromMaster = await fyersFromMaster(input);
      const fyers = fromMaster || (input.includes(':') ? input : `NSE:${input}`);
      return { input, fyers, fromMaster: Boolean(fromMaster) };
    }),
  );
  // Fyers symbol (upper) -> original caller input, for remapping the response.
  const backMap = new Map(mapping.map((m) => [m.fyers.toUpperCase(), m.input]));

  // ?debug=1 -> just show how each input resolved (no Fyers call). Handy to
  // confirm the Redis master lookup is working.
  if (['1', 'true', 'yes'].includes(String(req.query.debug || '').toLowerCase())) {
    return { resolved: mapping.map((m) => ({ input: m.input, fyers: m.fyers, fromMaster: m.fromMaster })) };
  }

  let status; let body;
  try {
    ({ status, body } = await fetchQuotes(mapping.map((m) => m.fyers)));
  } catch (e) {
    return reply.code(502).send({ error: `fyers request failed: ${e.message}` });
  }
  if (!body) return reply.code(502).send({ error: 'fyers returned an empty/invalid response', status });

  // Rewrite each quote's name back to what the caller sent.
  if (Array.isArray(body.d)) {
    body.d = body.d.map((row) => {
      const fy = row && row.n;
      const orig = fy ? backMap.get(String(fy).toUpperCase()) : undefined;
      return orig ? { ...row, n: orig, fyers_symbol: fy } : row;
    });
  }
  return reply.code(status === 200 ? 200 : status).send(body);
});

// -------- Indicators endpoint (legacy-compatible) ------------------------
// Computes a technical indicator on the latest candles for a symbol/timeframe.
// Matches the old API's request + response for SMA / EMA / Bollinger; other
// indicators reuse the same envelope.
//
//   /data/indicator?symbol=NIFTY_21JUL26_PE_24000&indicatorName=sma&frequency=5
//   /data/indicator?symbol=NIFTY&indicatorName=bolinger_band&frequency=5&length=20
//
// Supported indicatorName: sma, ema, vwap, bollinger_band, supertrend, rsi,
// atr, macd (aliases accepted, e.g. bb, super_trend). Optional params:
//   length (default per-indicator), stddev (bollinger, 2), multiplier
//   (supertrend, 3), fast/slow/signal (macd, 12/26/9).
//
// Response:
//   { data: { indicator, symbol, length, frequency, value, lastCandleTime } }
// where `value` is a number (sma/ema/vwap/rsi/atr) or an object
// (bollinger: {upperBand,lowerBand,middle}; supertrend: {value,direction};
//  macd: {macd,signal,histogram}).
app.get('/data/indicator', async (req, reply) => {
  if (!req.query.symbol) return reply.code(400).send({ error: 'symbol is required' });
  const name = req.query.indicatorName || req.query.indicator;
  if (!name) return reply.code(400).send({ error: 'indicatorName is required' });
  const key = canonicalName(name);
  if (!key) {
    return reply.code(400).send({ error: `unknown indicatorName: ${name}`, supported: Object.keys(INDICATORS) });
  }

  const symbol = resolveSymbol(req.query.symbol);
  const tf = frequencyToTf(req.query.frequency);
  const rawFreq = req.query.frequency;
  const freqOut = rawFreq !== undefined && /^\d+$/.test(String(rawFreq)) ? Number(rawFreq) : (rawFreq ?? tf);

  const numOr = (v) => (v !== undefined && v !== '' && Number.isFinite(Number(v)) ? Number(v) : undefined);
  const opts = {
    length: numOr(req.query.length),
    stddev: numOr(req.query.stddev),
    multiplier: numOr(req.query.multiplier),
    fast: numOr(req.query.fast),
    slow: numOr(req.query.slow),
    signal: numOr(req.query.signal),
  };

  // Fetch enough trailing candles for the indicator to converge.
  const lengthGuess = opts.length && opts.length > 0 ? opts.length : INDICATORS[key].defLen;
  const need = INDICATORS[key].warmup(lengthGuess || 1);
  const limit = Math.min(Math.max(need, 60), 5000);

  const rows = await fetchCandles(symbol, tf, null, null, limit);
  if (rows === null) return reply.code(400).send({ error: `invalid frequency: ${rawFreq}` });
  if (!rows.length) {
    return reply.code(404).send({ error: `no candles for symbol '${symbol}' at frequency '${rawFreq ?? tf}'` });
  }

  const candles = rows.map((r) => ({
    t: Math.floor(new Date(r.bucket_start).getTime() / 1000),
    o: Number(r.open), h: Number(r.high), l: Number(r.low), c: Number(r.close), v: Number(r.volume) || 0,
  }));

  const out = compute(key, candles, opts);
  if (out.error) return reply.code(400).send({ error: out.error });
  if (out.value === null || out.value === undefined) {
    return reply.code(422).send({
      error: `not enough data to compute ${out.label} (have ${candles.length} candles, need more)`,
    });
  }

  return {
    data: {
      indicator: out.label,
      symbol,
      length: out.length,
      frequency: freqOut,
      ...out.extra, // stddev / multiplier / fast / slow / signal where relevant
      value: out.value,
      lastCandleTime: candles[candles.length - 1].t, // epoch seconds
    },
  };
});

// -------- Manual data-fill service ---------------------------------------
// Trigger a backfill/overwrite from UI or Postman; runs in a background worker
// with full logging in fill_jobs / fill_symbol_log.
//
//   POST /fill  { from, to, symbol, resolution?, overwrite?, onlyMissing?,
//                 options?, expiry?, band? }
//   GET  /fill/jobs?limit=      -> recent runs
//   GET  /fill/:id              -> job status + summary
//   GET  /fill/:id/symbols?status=invalid   -> per-symbol log
//   GET  /fill/:id/report       -> counts + problem symbols (invalid/no_data/error)
app.post('/fill', async (req, reply) => {
  if (FILL_API_KEY && req.headers['x-api-key'] !== FILL_API_KEY) {
    return reply.code(401).send({ error: 'unauthorized (missing/invalid x-api-key)' });
  }
  const b = req.body || {};
  if (!b.symbol) return reply.code(400).send({ error: 'symbol is required' });
  if (!b.from || !b.to) return reply.code(400).send({ error: 'from and to (yyyy-mm-dd) are required' });
  if (!/^\d{4}-\d{2}-\d{2}$/.test(b.from) || !/^\d{4}-\d{2}-\d{2}$/.test(b.to)) {
    return reply.code(400).send({ error: 'from/to must be yyyy-mm-dd' });
  }
  const params = {
    from: b.from, to: b.to, symbol: String(b.symbol).trim(),
    resolution: b.resolution || null,
    overwrite: b.overwrite !== false,       // default true
    onlyMissing: !!b.onlyMissing,           // fill only gaps (no overwrite)
    options: !!b.options,                   // enumerate option chain for an underlying
    expiry: b.expiry || null,               // all-remaining | current-month | DDMONYY
    band: b.band != null ? Number(b.band) : 20,
  };
  const { rows } = await query(
    "INSERT INTO fill_jobs (status, source, params) VALUES ('queued','api',$1) RETURNING id",
    [params],
  );
  const jobId = rows[0].id;
  const child = spawn(process.execPath, [FILL_WORKER, '--job', String(jobId)], { detached: true, stdio: 'ignore' });
  child.unref();
  return reply.code(202).send({ jobId, status: 'queued', poll: `/fill/${jobId}` });
});

app.get('/fill/jobs', async (req) => {
  const limit = Math.min(Number(req.query.limit || 50), 500);
  const { rows } = await query('SELECT * FROM fill_jobs ORDER BY created_at DESC LIMIT $1', [limit]);
  return { count: rows.length, jobs: rows };
});

// Parse a numeric path id, or null if it isn't a positive integer.
const parseId = (v) => {
  const n = Number(v);
  return Number.isInteger(n) && n > 0 ? n : null;
};

app.get('/fill/:id', async (req, reply) => {
  const id = parseId(req.params.id);
  if (id === null) return reply.code(400).send({ error: 'id must be a positive integer' });
  const { rows } = await query('SELECT * FROM fill_jobs WHERE id = $1', [id]);
  if (!rows.length) return reply.code(404).send({ error: 'job not found' });
  return rows[0];
});

app.get('/fill/:id/symbols', async (req, reply) => {
  const id = parseId(req.params.id);
  if (id === null) return reply.code(400).send({ error: 'id must be a positive integer' });
  const status = req.query.status || null;
  const limit = Math.min(Number(req.query.limit || 2000), 50000);
  const { rows } = await query(
    `SELECT symbol, fy_symbol, status, downloaded, upserted, retries, error, ts
       FROM fill_symbol_log
      WHERE job_id = $1 AND ($2::text IS NULL OR status = $2)
      ORDER BY status, symbol LIMIT $3`,
    [id, status, limit],
  );
  return { count: rows.length, symbols: rows };
});

// Invalid/incorrect-symbol report for a job.
app.get('/fill/:id/report', async (req, reply) => {
  const id = parseId(req.params.id);
  if (id === null) return reply.code(400).send({ error: 'id must be a positive integer' });
  const { rows: counts } = await query(
    'SELECT status, count(*)::int AS n FROM fill_symbol_log WHERE job_id = $1 GROUP BY status ORDER BY status',
    [id],
  );
  const { rows: problems } = await query(
    `SELECT symbol, fy_symbol, status, error FROM fill_symbol_log
      WHERE job_id = $1 AND status IN ('invalid','error','no_data')
      ORDER BY status, symbol LIMIT 10000`,
    [id],
  );
  return { job_id: id, counts, problems };
});

const start = async () => {
  await pool.query('SELECT 1');
  await refreshIndexMaster().catch((e) => log.error('index-master init failed', { err: e.message }));
  startIndexMasterRefresh();
  await symbolSearch.init().catch((e) => log.error('symbol-search init failed', { err: e.message }));
  await app.listen({ port: config.api.port, host: config.api.host });
  log.info('candle API listening', { port: config.api.port });
};

start().catch((e) => {
  log.error('api fatal', { err: e.message });
  process.exit(1);
});
