import Fastify from 'fastify';
import { config } from './config.js';
import { log } from './logger.js';
import { pool, query } from './db.js';
import { tfToInterval, tfToTable } from './timeframe.js';

const app = Fastify({ logger: false });

// CORS — allow any origin (read-only public candle data), and answer the
// browser's preflight OPTIONS request. Runs before routing so OPTIONS never
// 404s.
app.addHook('onRequest', (req, reply, done) => {
  reply.header('Access-Control-Allow-Origin', '*');
  reply.header('Access-Control-Allow-Methods', 'GET, OPTIONS');
  reply.header('Access-Control-Allow-Headers', '*');
  if (req.method === 'OPTIONS') {
    reply.code(204).send();
    return;
  }
  done();
});

// Bare index names (as used by the legacy API) -> stored symbols.
const SYMBOL_ALIAS = {
  NIFTY: 'INDEX_NIFTY',
  BANKNIFTY: 'INDEX_BANKNIFTY',
  SENSEX: 'INDEX_SENSEX',
  FINNIFTY: 'INDEX_FINNIFTY',
  MIDCPNIFTY: 'INDEX_MIDCPNIFTY',
  BANKEX: 'INDEX_BANKEX',
};
const resolveSymbol = (s) => SYMBOL_ALIAS[String(s || '').toUpperCase()] || s;

// Legacy `frequency` (Fyers-style) -> new tf token. Digits => minutes.
function frequencyToTf(freq) {
  if (freq === undefined || freq === null || freq === '') return '1m';
  const s = String(freq).trim().toLowerCase();
  if (s === 'd' || s === '1d' || s === 'day' || s === 'daily') return 'daily';
  if (s === 'w' || s === '1w') return '1w';
  if (/^\d+$/.test(s)) return `${s}m`;
  return s;
}

// Core fetch shared by both endpoints. Returns candle rows (asc by time), or
// null if the timeframe is invalid.
async function fetchCandles(symbol, tf, fromIso, toIso, limit) {
  const table = tfToTable(tf);
  if (table) {
    const { rows } = await query(
      `SELECT bucket_start, open, high, low, close, volume, oi, tick_count, is_final FROM (
         SELECT c.bucket_start, c.open, c.high, c.low, c.close, c.volume, c.oi, c.tick_count, c.is_final
         FROM ${table} c
         WHERE c.instrument_id = (SELECT instrument_id FROM instruments WHERE symbol = $1)
           AND ($2::timestamptz IS NULL OR c.bucket_start >= $2)
           AND ($3::timestamptz IS NULL OR c.bucket_start <  $3)
         ORDER BY c.bucket_start DESC
         LIMIT $4
       ) s ORDER BY bucket_start ASC`,
      [symbol, fromIso, toIso, limit],
    );
    return rows;
  }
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

// -------- Legacy-compatible endpoint -------------------------------------
// Matches the old API's request params and response shape so existing algos
// work unchanged. `userId` / `brokerName` are accepted and ignored.
//   /data/candle?symbol=NIFTY&from=2026-05-21&to=2026-05-31&frequency=15
// Response: { "candles": [ { time(epoch s), open, high, low, close, volume, oi } ] }
app.get('/data/candle', async (req, reply) => {
  if (!req.query.symbol) return reply.code(400).send({ error: 'symbol is required' });
  const symbol = resolveSymbol(req.query.symbol);
  const tf = frequencyToTf(req.query.frequency);

  // Legacy dates are yyyy-mm-dd; `to` is treated as inclusive of that whole day.
  const fromIso = req.query.from ? new Date(`${req.query.from}T00:00:00Z`).toISOString() : null;
  const toIso = req.query.to
    ? new Date(new Date(`${req.query.to}T00:00:00Z`).getTime() + 86_400_000).toISOString()
    : null;
  if ((req.query.from && fromIso === 'Invalid Date') || (req.query.to && toIso === 'Invalid Date')) {
    return reply.code(400).send({ error: 'invalid from/to (use yyyy-mm-dd)' });
  }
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

const start = async () => {
  await pool.query('SELECT 1');
  await app.listen({ port: config.api.port, host: config.api.host });
  log.info('candle API listening', { port: config.api.port });
};

start().catch((e) => {
  log.error('api fatal', { err: e.message });
  process.exit(1);
});
