#!/usr/bin/env node
/*
 * Fyers historical backfill — single-file utility.
 * Imports historical OHLCV from the Fyers History API into the SAME TimescaleDB
 * schema used by the live pipeline, so historical and live data are identical.
 *
 *   1-minute  -> candles_1m   (the canonical live table)
 *   other TF  -> candles_<tf> (auto-created sibling hypertable, same structure)
 *
 * Features: internal<->Fyers symbol conversion (centralized), auto-chunking to
 * Fyers limits (100d intraday / 366d daily), rate limiting, retry w/ exponential
 * backoff, DB high-water-mark resume, idempotent upserts (no duplicates),
 * detailed logging. No login/token generation — reads a provided access_token.
 *
 * Usage:
 *   node scripts/fyers_backfill.js --symbol NIFTY_28JUL26_PE_24500 \
 *        --from 2023-01-01 --to 2025-07-11 --resolution 1 [--config fyers.json]
 *   Flags: --dry-run  --restart  --fy-symbol NSE:...  --exchange NSE
 *          --cont      --no-overwrite
 *
 * DB creds come from .env (PGHOST/PGPORT/PGDATABASE/PGUSER/PGPASSWORD).
 * Fyers creds come from the --config JSON (access_token, apiKey, userId, ...).
 */
import 'dotenv/config';
import fs from 'node:fs';
import pg from 'pg';
import { getAccessToken } from '../src/fyers_auth.js';

// ------------------------------------------------------------------ CLI ----
function parseArgs(argv) {
  const a = { resolution: '1', config: 'fyers.json' };
  for (let i = 2; i < argv.length; i++) {
    const t = argv[i];
    if (t === '--dry-run') a.dryRun = true;
    else if (t === '--restart') a.restart = true;
    else if (t === '--cont') a.cont = true;
    else if (t === '--no-overwrite') a.noOverwrite = true;
    else if (t === '--oi') a.oi = true;
    else if (t === '--oi-only') { a.oi = true; a.oiOnly = true; }
    else if (t.startsWith('--')) a[t.slice(2)] = argv[++i];
  }
  return a;
}
const args = parseArgs(process.argv);

function die(msg) { console.error('ERROR: ' + msg); process.exit(1); }
if (!args.symbol) die('--symbol is required');
if (!args.from || !args.to) die('--from and --to (yyyy-mm-dd) are required');

// -------------------------------------------------------------- logging ----
const t0 = Date.now();
const log = (msg, extra) =>
  console.log(JSON.stringify({ t: new Date().toISOString(), msg, ...(extra || {}) }));

// --------------------------------------------------------- fyers config ----
// apiKey (app_id) is static -> env FYERS_API_KEY or fyers.json. The access_token
// rotates daily and is NEVER hardcoded: it's passed down by a parent driver via
// FYERS_ACCESS_TOKEN, or fetched fresh from MySQL. (Skipped for --dry-run.)
async function loadFyersConfig(path, needToken = true) {
  let c = {};
  if (fs.existsSync(path)) { try { c = JSON.parse(fs.readFileSync(path, 'utf8')); } catch { /* ignore */ } }
  const apiKey = process.env.FYERS_API_KEY || c.apiKey;
  if (!apiKey) die('apiKey missing: set FYERS_API_KEY or apiKey in fyers.json');

  let access_token = '';
  if (needToken) {
    access_token = process.env.FYERS_ACCESS_TOKEN || '';
    if (!access_token) {
      try { access_token = await getAccessToken(); }
      catch (e) { die(`could not read Fyers access_token from DB: ${e.message}`); }
    }
  }
  return { apiKey, access_token, maxRequestsPerSecond: c.maxRequestsPerSecond, maxRetries: c.maxRetries };
}

// ------------------------------------------------- symbol conversion -------
const MONTHS = { JAN: 1, FEB: 2, MAR: 3, APR: 4, MAY: 5, JUN: 6, JUL: 7, AUG: 8, SEP: 9, OCT: 10, NOV: 11, DEC: 12 };
const MON_ABBR = Object.keys(MONTHS);
const WEEKLY_MCODE = { 10: 'O', 11: 'N', 12: 'D' };
const INDEX = {
  NIFTY: { fyers: 'NSE:NIFTY50-INDEX', internal: 'INDEX_NIFTY' },
  BANKNIFTY: { fyers: 'NSE:NIFTYBANK-INDEX', internal: 'INDEX_BANKNIFTY' },
  FINNIFTY: { fyers: 'NSE:FINNIFTY-INDEX', internal: 'INDEX_FINNIFTY' },
  MIDCPNIFTY: { fyers: 'NSE:MIDCPNIFTY-INDEX', internal: 'INDEX_MIDCPNIFTY' },
  SENSEX: { fyers: 'BSE:SENSEX-INDEX', internal: 'INDEX_SENSEX' },
  BANKEX: { fyers: 'BSE:BANKEX-INDEX', internal: 'INDEX_BANKEX' },
};
const BSE_UNDERLYINGS = new Set(['SENSEX', 'BANKEX']);
const daysInMonth = (y, m) => new Date(Date.UTC(y, m, 0)).getUTCDate();

// Parse our internal symbol into a structured descriptor.
function parseInternal(sym) {
  const opt = /^([A-Z]+)_(\d{2})([A-Z]{3})(\d{2})_(CE|PE)_(\d+(?:\.\d+)?)$/.exec(sym);
  if (opt) {
    const [, und, dd, mon, yy, type, strike] = opt;
    if (!MONTHS[mon]) die(`bad month in symbol: ${mon}`);
    const year = 2000 + Number(yy);
    return {
      kind: 'OPTION', underlying: und, day: Number(dd), mon, monthNum: MONTHS[mon],
      year, type, strike, strikeStr: String(Number(strike)),
      expiry: `${year}-${String(MONTHS[mon]).padStart(2, '0')}-${dd}`,
      internal: sym,
    };
  }
  if (INDEX[sym]) return { kind: 'INDEX', underlying: sym, internal: INDEX[sym].internal };
  return { kind: 'EQUITY', underlying: sym, internal: sym };
}

// internal -> Fyers
function toFyers(d, exchangeOverride) {
  if (d.kind === 'INDEX') return INDEX[d.underlying].fyers;
  if (d.kind === 'EQUITY') return `${exchangeOverride || 'NSE'}:${d.underlying}-EQ`;
  // OPTION
  const exch = exchangeOverride || (BSE_UNDERLYINGS.has(d.underlying) ? 'BSE' : 'NSE');
  const yy = String(d.year).slice(-2);
  const dim = daysInMonth(d.year, d.monthNum);
  const monthly = d.day + 7 > dim; // last weekly slot of the month => monthly contract
  if (monthly) return `${exch}:${d.underlying}${yy}${d.mon}${d.strikeStr}${d.type}`;
  const mcode = d.monthNum <= 9 ? String(d.monthNum) : WEEKLY_MCODE[d.monthNum];
  const dd = String(d.day).padStart(2, '0');
  return `${exch}:${d.underlying}${yy}${mcode}${dd}${d.strikeStr}${d.type}`;
}

// ------------------------------------------------ resolution / tables ------
const DAILY = new Set(['D', '1D', '1W', '1M']);
function resToTable(res, prefix = '') {
  const map = {
    '5S': '5s', '10S': '10s', '15S': '15s', '30S': '30s', '45S': '45s',
    '1': '1m', '2': '2m', '3': '3m', '5': '5m', '10': '10m', '15': '15m',
    '20': '20m', '30': '30m', '45': '45m', '60': '60m', '120': '120m',
    '180': '180m', '240': '240m', D: '1d', '1D': '1d', '1W': '1w', '1M': '1mo',
  };
  const suf = map[res];
  if (!suf) die(`unsupported resolution: ${res}`);
  return `${prefix}candles_${suf}`; // e.g. 'stock_' -> stock_candles_15m
}
const chunkDaysFor = (res) => (DAILY.has(res) ? 366 : 100);

// ------------------------------------------------------------ date utils ---
const parseDay = (s) => { const [y, m, d] = s.split('-').map(Number); return new Date(Date.UTC(y, m - 1, d)); };
const fmtDay = (dt) => dt.toISOString().slice(0, 10);
const addDays = (dt, n) => new Date(dt.getTime() + n * 86400000);

// --------------------------------------------------- rate limit + retry ----
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
let lastReq = 0;
async function throttle(minIntervalMs) {
  const wait = lastReq + minIntervalMs - Date.now();
  if (wait > 0) await sleep(wait);
  lastReq = Date.now();
}

async function fyersHistory({ fySymbol, resolution, from, to, cont, oi, cfg, minIntervalMs, maxRetries }) {
  const url = new URL('https://api-t1.fyers.in/data/history');
  url.search = new URLSearchParams({
    symbol: fySymbol, resolution, date_format: '1',
    range_from: from, range_to: to, cont_flag: cont ? '1' : '',
    oi_flag: oi ? '1' : '',
  }).toString();
  const headers = { Authorization: `${cfg.apiKey}:${cfg.access_token}` };

  let attempt = 0, retries = 0;
  for (;;) {
    await throttle(minIntervalMs);
    let res, body;
    try {
      const ctrl = new AbortController();
      const to_ = setTimeout(() => ctrl.abort(), 30_000);
      res = await fetch(url, { headers, signal: ctrl.signal });
      clearTimeout(to_);
      body = await res.json().catch(() => ({}));
    } catch (e) {
      body = { s: 'error', _neterr: e.message };
    }

    const status = res?.status ?? 0;
    const ok = status === 200 && body && body.s === 'ok';
    const noData = body && (body.s === 'no_data' || (body.s === 'ok' && (!body.candles || body.candles.length === 0)));
    if (ok) return { candles: body.candles || [], retries };
    if (noData) return { candles: [], retries };

    // A non-existent / expired / never-listed contract ("Invalid symbol") is
    // effectively "no data for this contract" — return empty instead of failing,
    // so a bulk driver can skip it and keep going. (A wrong symbol FORMAT would
    // make every contract empty, which the driver's with_data=0 summary reveals.)
    const invalidSymbol = body && body.s === 'error' && /invalid symbol/i.test(body?.message || '');
    if (invalidSymbol) return { candles: [], retries, invalidSymbol: true };

    // auth / bad-request errors are not retriable
    const authErr = status === 401 || status === 403 || /invalid.*token|expired/i.test(body?.message || '');
    const retriable = !authErr && (status === 429 || status >= 500 || status === 0 || body?._neterr);
    if (!retriable || attempt >= maxRetries) {
      throw new Error(`Fyers request failed (status ${status}, s=${body?.s}, msg=${body?.message || body?._neterr || 'n/a'})`);
    }
    attempt++; retries++;
    const retryAfter = Number(res?.headers?.get?.('retry-after'));
    const backoff = retryAfter ? retryAfter * 1000 : Math.min(30_000, 1000 * 2 ** (attempt - 1)) + Math.random() * 500;
    log('retry', { attempt, status, s: body?.s, backoff_ms: Math.round(backoff) });
    await sleep(backoff);
  }
}

// --------------------------------------------------------------- database ---
const pool = new pg.Pool({
  host: process.env.PGHOST, port: Number(process.env.PGPORT || 5432),
  database: process.env.PGDATABASE, user: process.env.PGUSER, password: process.env.PGPASSWORD,
  max: 4, connectionTimeoutMillis: 10_000,
});

async function ensureInstrument(d) {
  let type = d.kind; // INDEX | OPTION | EQUITY
  const { rows } = await pool.query(
    `INSERT INTO instruments (symbol, instrument_type, underlying, expiry, option_type, strike, display_name)
     VALUES ($1,$2,$3,$4,$5,$6,$7)
     ON CONFLICT (symbol) DO UPDATE SET last_seen = now()
     RETURNING instrument_id`,
    [
      d.internal, type, d.underlying,
      d.expiry || null, d.type || null,
      d.strike != null ? Number(d.strike) : null,
      d.kind === 'OPTION' ? `${d.underlying} ${d.day}${d.mon}${String(d.year).slice(-2)} ${d.type} ${d.strikeStr}` : d.underlying,
    ],
  );
  return rows[0].instrument_id;
}

const ensuredTables = new Set(['candles_1m']); // 1m already exists in schema
async function ensureTable(table) {
  if (ensuredTables.has(table)) return;
  await pool.query(`
    CREATE TABLE IF NOT EXISTS ${table} (
      instrument_id BIGINT NOT NULL REFERENCES instruments(instrument_id),
      bucket_start  TIMESTAMPTZ NOT NULL,
      open  DOUBLE PRECISION NOT NULL,
      high  DOUBLE PRECISION NOT NULL,
      low   DOUBLE PRECISION NOT NULL,
      close DOUBLE PRECISION NOT NULL,
      volume BIGINT NOT NULL DEFAULT 0,
      oi BIGINT,
      tick_count INTEGER NOT NULL DEFAULT 0,
      is_final BOOLEAN NOT NULL DEFAULT TRUE,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    SELECT create_hypertable('${table}','bucket_start', chunk_time_interval => INTERVAL '30 days', if_not_exists => TRUE);
    CREATE UNIQUE INDEX IF NOT EXISTS uq_${table} ON ${table} (instrument_id, bucket_start);
  `);
  ensuredTables.add(table);
  log('table ready', { table });
}

// Coverage of existing data within the requested range.
async function rangeCoverage(table, instrumentId, from, to) {
  const { rows } = await pool.query(
    `SELECT min(bucket_start) AS mn, max(bucket_start) AS mx FROM ${table}
      WHERE instrument_id = $1 AND bucket_start >= $2 AND bucket_start < $3`,
    [instrumentId, from, to],
  );
  return {
    mn: rows[0].mn ? new Date(rows[0].mn) : null,
    mx: rows[0].mx ? new Date(rows[0].mx) : null,
  };
}

async function upsertCandles(table, instrumentId, candles, overwrite, oiEnabled) {
  if (candles.length === 0) return 0;
  const ids = [], ts = [], o = [], h = [], l = [], c = [], v = [], oi = [];
  for (const k of candles) {
    ids.push(instrumentId);
    ts.push(new Date(k[0] * 1000).toISOString());
    o.push(k[1]); h.push(k[2]); l.push(k[3]); c.push(k[4]);
    v.push(k[5] != null ? Math.round(k[5]) : 0);
    oi.push(k.length >= 7 && k[6] != null ? Math.round(k[6]) : null); // OI = 7th element when oi_flag=1
  }
  // On overwrite, only touch oi when we actually fetched it (don't null out
  // OI that a prior enrichment set).
  const oiSet = oiEnabled ? ', oi=EXCLUDED.oi' : '';
  const conflict = overwrite
    ? `DO UPDATE SET open=EXCLUDED.open, high=EXCLUDED.high, low=EXCLUDED.low,
        close=EXCLUDED.close, volume=EXCLUDED.volume${oiSet}, is_final=TRUE, updated_at=now()`
    : `DO NOTHING`;
  const res = await pool.query(
    `INSERT INTO ${table}
       (instrument_id, bucket_start, open, high, low, close, volume, oi, tick_count, is_final)
     SELECT id, ts, o, h, l, c, vol, oi_, 0, TRUE FROM unnest(
       $1::bigint[], $2::timestamptz[], $3::float8[], $4::float8[],
       $5::float8[], $6::float8[], $7::bigint[], $8::bigint[]
     ) AS t(id, ts, o, h, l, c, vol, oi_)
     ON CONFLICT (instrument_id, bucket_start) ${conflict}`,
    [ids, ts, o, h, l, c, v, oi],
  );
  return res.rowCount;
}

// OI-only enrichment: fill oi on EXISTING rows without touching OHLCV.
// Used by the EOD enrichment pass over live-captured days.
async function updateOiOnly(table, instrumentId, candles) {
  if (candles.length === 0) return 0;
  const ts = [], oi = [];
  for (const k of candles) {
    if (k.length < 7 || k[6] == null) continue;
    ts.push(new Date(k[0] * 1000).toISOString());
    oi.push(Math.round(k[6]));
  }
  if (ts.length === 0) return 0;
  const res = await pool.query(
    `UPDATE ${table} c SET oi = u.oi, updated_at = now()
       FROM unnest($1::timestamptz[], $2::bigint[]) AS u(ts, oi)
      WHERE c.instrument_id = $3 AND c.bucket_start = u.ts`,
    [ts, oi, instrumentId],
  );
  return res.rowCount;
}

// ------------------------------------------------------------------- main ---
async function main() {
  const cfg = await loadFyersConfig(args.config, !args.dryRun);
  const rps = Number(cfg.maxRequestsPerSecond || 3);
  const minIntervalMs = Math.ceil(1000 / rps);
  const maxRetries = Number(cfg.maxRetries || 5);

  const desc = parseInternal(args.symbol);
  const fySymbol = args['fy-symbol'] || toFyers(desc, args.exchange);
  const table = resToTable(args.resolution, args['table-prefix'] || '');
  const from = parseDay(args.from);
  const to = parseDay(args.to);
  if (to < from) die('--to is before --from');

  log('backfill start', {
    symbol: args.symbol, internal: desc.internal, fyers: fySymbol,
    kind: desc.kind, resolution: args.resolution, table,
    range: `${args.from}..${args.to}`, dryRun: !!args.dryRun,
    oi: !!args.oi, oiOnly: !!args.oiOnly,
  });

  // resume via DB high-water mark (unless --restart). Disabled for --oi-only,
  // which enriches EXISTING rows across the whole range (high-water would skip them).
  let effectiveFrom = from;
  if (!args.dryRun) {
    await ensureTable(table);
    const instrumentIdEarly = await ensureInstrument(desc);
    desc._id = instrumentIdEarly;
    if (!args.restart && !args.oiOnly) {
      // Gap-aware resume. Only fast-forward past existing data when that data
      // is contiguous from the START of the range (a genuine interrupted-run
      // resume). If existing data sits later in the range (a gap before it),
      // import the full range so the script fills the gap itself — no --restart
      // and no manual deletes needed.
      const cov = await rangeCoverage(table, instrumentIdEarly, from.toISOString(), addDays(to, 1).toISOString());
      if (cov.mx) {
        const headThreshold = addDays(from, 10); // data within ~10d of `from` == fills from the start
        if (cov.mn && cov.mn.getTime() <= headThreshold.getTime()) {
          const resumeFrom = parseDay(fmtDay(cov.mx)); // re-fetch last day (idempotent)
          if (resumeFrom > effectiveFrom) {
            effectiveFrom = resumeFrom;
            log('resume', { mode: 'forward-fill', high_water_mark: cov.mx.toISOString(), resume_from: fmtDay(effectiveFrom) });
          }
        } else {
          log('resume', {
            mode: 'gap-fill',
            note: 'existing data not at range start; importing full range to fill the gap',
            earliest_existing: cov.mn ? cov.mn.toISOString() : null,
          });
        }
      }
    }
  }

  // build chunk plan
  const span = chunkDaysFor(args.resolution);
  const chunks = [];
  for (let s = effectiveFrom; s <= to; s = addDays(s, span)) {
    const e = addDays(s, span - 1);
    chunks.push({ from: fmtDay(s), to: fmtDay(e > to ? to : e) });
  }
  log('chunk plan', { chunks: chunks.length, days_per_chunk: span });

  if (args.dryRun) {
    chunks.forEach((c, i) => log('chunk', { i: i + 1, ...c }));
    log('dry-run complete (no API/DB calls)');
    await pool.end();
    return;
  }

  const instrumentId = desc._id;
  let totalCandles = 0, totalRows = 0, totalRetries = 0, invalidSeen = false;
  for (let i = 0; i < chunks.length; i++) {
    const ch = chunks[i];
    try {
      const { candles, retries, invalidSymbol } = await fyersHistory({
        fySymbol, resolution: args.resolution, from: ch.from, to: ch.to,
        cont: args.cont, oi: args.oi, cfg, minIntervalMs, maxRetries,
      });
      if (invalidSymbol) invalidSeen = true;
      const rows = args.oiOnly
        ? await updateOiOnly(table, instrumentId, candles)
        : await upsertCandles(table, instrumentId, candles, !args.noOverwrite, args.oi);
      totalCandles += candles.length; totalRows += rows; totalRetries += retries;
      log('chunk done', {
        i: i + 1, of: chunks.length, range: `${ch.from}..${ch.to}`,
        downloaded: candles.length, upserted: rows, skipped: candles.length - rows, retries,
      });
    } catch (e) {
      log('chunk failed', { i: i + 1, range: `${ch.from}..${ch.to}`, err: e.message });
      throw e; // stop; rerun resumes from DB high-water mark
    }
  }

  log('backfill complete', {
    symbol: args.symbol, fyers: fySymbol, resolution: args.resolution, table,
    chunks: chunks.length, downloaded: totalCandles, upserted: totalRows,
    retries: totalRetries, invalid_symbol: invalidSeen && totalCandles === 0,
    seconds: ((Date.now() - t0) / 1000).toFixed(1),
  });
  await pool.end();
}

main().catch((e) => { log('fatal', { err: e.message }); pool.end().finally(() => process.exit(1)); });
