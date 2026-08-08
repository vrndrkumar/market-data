#!/usr/bin/env node
/*
 * Per-minute Fyers "confirm" service (long-running).
 * A few seconds after each minute closes, it fetches Fyers History 1m for a
 * small, focused set of instruments the algo trades and overwrites candles_1m
 * with the authoritative Fyers OHLCV (+OI), marking them confirmed=true so the
 * live tick projector won't clobber them. The higher-timeframe rollups are then
 * refreshed for the window.
 *
 * Scope (default): NIFTY + SENSEX index, plus ATM ± CONFIRM_BAND strikes (CE+PE)
 * of the current-week expiry = 7 instruments per underlying, 14 total. Well under
 * the Fyers 10/sec & 200/min limits.
 *
 * Env: CONFIRM_BAND(1) CONFIRM_DELAY_MS(2500) CONFIRM_WINDOW_MIN(3)
 *      FYERS_API_KEY, plus PG* and MySQL (for the daily token via fyers_auth).
 */
import 'dotenv/config';
import fs from 'node:fs';
import pg from 'pg';
import { getAccessToken } from '../src/fyers_auth.js';
import { config } from '../src/config.js';
import { isTradingDay } from '../src/session.js';

const BAND = Number(process.env.CONFIRM_BAND || 1);
const DELAY_MS = Number(process.env.CONFIRM_DELAY_MS || 500);   // start fetching this soon after minute close
const WINDOW_MIN = Number(process.env.CONFIRM_WINDOW_MIN || 3);
const RPS = Number(process.env.CONFIRM_RPS || 8);              // request start rate (< Fyers' 10/sec)
const CONFIG = process.env.FYERS_CONFIG || 'fyers.json';

const UNDERLYINGS = [
  { name: 'NIFTY', step: 50, fyIndex: 'NSE:NIFTY50-INDEX', indexSymbol: 'INDEX_NIFTY' },
  { name: 'SENSEX', step: 100, fyIndex: 'BSE:SENSEX-INDEX', indexSymbol: 'INDEX_SENSEX' },
];
const MON = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'];
const WEEKLY_MCODE = { 10: 'O', 11: 'N', 12: 'D' };
const BSE = new Set(['SENSEX', 'BANKEX']);

const log = (msg, extra) => console.log(JSON.stringify({ t: new Date().toISOString(), svc: 'confirm', msg, ...(extra || {}) }));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function apiKey() {
  let k = process.env.FYERS_API_KEY;
  if (!k && fs.existsSync(CONFIG)) { try { k = JSON.parse(fs.readFileSync(CONFIG, 'utf8')).apiKey; } catch {} }
  return k;
}

const pool = new pg.Pool({
  host: process.env.PGHOST, port: Number(process.env.PGPORT || 5432),
  database: process.env.PGDATABASE, user: process.env.PGUSER, password: process.env.PGPASSWORD, max: 3,
});

// --- IST helpers ---
const istYmd = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date());
function istMinutes() {
  const p = new Intl.DateTimeFormat('en-GB', { timeZone: 'Asia/Kolkata', hour: '2-digit', minute: '2-digit', hour12: false }).formatToParts(new Date());
  return Number(p.find((x) => x.type === 'hour').value) * 60 + Number(p.find((x) => x.type === 'minute').value);
}
// Market window from config (IST). +1 min past close so the final bar (e.g. the
// 15:39->15:40 CAS bar) still gets a confirm pass. Weekends are excluded.
const toMin = (hhmm) => { const [h, m] = hhmm.split(':').map(Number); return h * 60 + m; };
const OPEN_MIN = toMin(config.session.start);   // 09:15 -> 555
const CLOSE_MIN = toMin(config.session.end);    // 15:40 -> 940
const inMarket = () => {
  if (!isTradingDay()) return false;            // no confirms on mock/weekend days
  const t = istMinutes();
  return t >= OPEN_MIN && t <= CLOSE_MIN + 1;   // e.g. 09:15..15:41 IST
};

// --- token cache (rotates daily) ---
let tok = { v: null, day: null };
async function token() {
  const day = istYmd();
  if (tok.day !== day || !tok.v) tok = { v: await getAccessToken(), day };
  return tok.v;
}

// --- option -> Fyers symbol from parts ---
const daysInMonth = (y, m) => new Date(Date.UTC(y, m, 0)).getUTCDate();
// Recover the calendar Y/M/D from an expiry that may arrive as a 'YYYY-MM-DD'
// string OR a JS Date. Timezone-proof: for a Date we read the IST calendar date
// (DATE columns get parsed to LOCAL/IST midnight, so getUTCDate() would be a day
// early on an IST host).
function expiryYMD(expiry) {
  const s = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(expiry || ''));
  if (s) return { y: Number(s[1]), mo: Number(s[2]), day: Number(s[3]) };
  const p = new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit' })
    .formatToParts(new Date(expiry));
  const g = (t) => Number(p.find((x) => x.type === t).value);
  return { y: g('year'), mo: g('month'), day: g('day') };
}
function optFy(und, expiryDate, type, strike) {
  const { y, mo, day } = expiryYMD(expiryDate);
  const exch = BSE.has(und) ? 'BSE' : 'NSE';
  const yy = String(y).slice(-2);
  const monthly = day + 7 > daysInMonth(y, mo);
  const strikeStr = String(Number(strike));
  if (monthly) return `${exch}:${und}${yy}${MON[mo - 1]}${strikeStr}${type}`;
  const mcode = mo <= 9 ? String(mo) : WEEKLY_MCODE[mo];
  return `${exch}:${und}${yy}${mcode}${String(day).padStart(2, '0')}${strikeStr}${type}`;
}

// --- Fyers History fetch (narrow epoch window; 1 retry) ---
async function fetchFy(fySymbol, fromEpoch, toEpoch, key, tk, oi) {
  const url = new URL('https://api-t1.fyers.in/data/history');
  url.search = new URLSearchParams({
    symbol: fySymbol, resolution: '1', date_format: '0',
    range_from: String(fromEpoch), range_to: String(toEpoch), cont_flag: '', oi_flag: oi ? '1' : '',
  }).toString();
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      const res = await fetch(url, { headers: { Authorization: `${key}:${tk}` } });
      const body = await res.json().catch(() => ({}));
      if (res.status === 200 && body.s === 'ok') return body.candles || [];
      if (body.s === 'no_data') return [];
      if (res.status === 429 || res.status >= 500) { await sleep(500); continue; }
      return []; // invalid symbol / other -> skip
    } catch { await sleep(500); }
  }
  return [];
}

async function upsert(instrumentId, candles) {
  if (!candles.length) return 0;
  const ts = [], o = [], h = [], l = [], c = [], v = [], oi = [];
  for (const k of candles) {
    ts.push(new Date(k[0] * 1000).toISOString());
    o.push(k[1]); h.push(k[2]); l.push(k[3]); c.push(k[4]);
    v.push(k[5] != null ? Math.round(k[5]) : 0);
    oi.push(k.length >= 7 && k[6] != null ? Math.round(k[6]) : null);
  }
  const res = await pool.query(
    `INSERT INTO candles_1m (instrument_id,bucket_start,open,high,low,close,volume,oi,tick_count,is_final,confirmed)
     SELECT $1, ts, o,h,l,c,vol,oi_,0,TRUE,TRUE FROM unnest(
       $2::timestamptz[],$3::float8[],$4::float8[],$5::float8[],$6::float8[],$7::bigint[],$8::bigint[]
     ) AS t(ts,o,h,l,c,vol,oi_)
     ON CONFLICT (instrument_id,bucket_start) DO UPDATE SET
       open=EXCLUDED.open, high=EXCLUDED.high, low=EXCLUDED.low, close=EXCLUDED.close,
       volume=EXCLUDED.volume, oi=COALESCE(EXCLUDED.oi, candles_1m.oi),
       is_final=TRUE, confirmed=TRUE, updated_at=now()`,
    [instrumentId, ts, o, h, l, c, v, oi],
  );
  return res.rowCount;
}

async function instrumentId(symbol) {
  const { rows } = await pool.query('SELECT instrument_id FROM instruments WHERE symbol=$1', [symbol]);
  return rows.length ? rows[0].instrument_id : null;
}

// Priority order so the algo's decision symbols are confirmed FIRST:
//   tier 0 = indices, tier 1 = ATM CE/PE, tier 2 = ATM±1, ...
async function buildTargets() {
  const indexTargets = [];
  const optTargets = [];
  for (const u of UNDERLYINGS) {
    const idxId = await instrumentId(u.indexSymbol);
    if (idxId) indexTargets.push({ id: idxId, fy: u.fyIndex, oi: false });

    const cr = await pool.query(
      `SELECT close FROM candles_1m c JOIN instruments i USING (instrument_id)
        WHERE i.symbol=$1 ORDER BY c.bucket_start DESC LIMIT 1`, [u.indexSymbol]);
    if (!cr.rows.length) continue;
    const atm = Math.round(Number(cr.rows[0].close) / u.step) * u.step;

    const er = await pool.query(
      `SELECT min(expiry) AS e FROM instruments WHERE underlying=$1 AND instrument_type='OPTION' AND expiry >= CURRENT_DATE`,
      [u.name]);
    if (!er.rows[0].e) continue;
    const expiry = er.rows[0].e;

    const strikes = [];
    for (let k = -BAND; k <= BAND; k++) strikes.push(atm + k * u.step);
    const or = await pool.query(
      `SELECT instrument_id, option_type, strike, expiry FROM instruments
        WHERE underlying=$1 AND instrument_type='OPTION' AND expiry=$2 AND strike = ANY($3::numeric[])`,
      [u.name, expiry, strikes]);
    for (const r of or.rows) {
      const prio = Math.abs(Math.round((Number(r.strike) - atm) / u.step)); // 0 = ATM, 1 = ±1, ...
      optTargets.push({ id: r.instrument_id, fy: optFy(u.name, r.expiry, r.option_type, Number(r.strike)), oi: true, prio });
    }
  }
  optTargets.sort((a, b) => a.prio - b.prio); // ATM first
  return [...indexTargets, ...optTargets];    // indices before any option
}

async function cycle() {
  const key = apiKey();
  if (!key) { log('no apiKey'); return; }
  const tk = await token();
  const now = Math.floor(Date.now() / 1000);
  const from = now - WINDOW_MIN * 60;

  const targets = await buildTargets();
  const t0 = Date.now();
  let ok = 0, bars = 0;
  const gap = Math.ceil(1000 / RPS);
  // Fire fetches spaced by `gap` (keeps start-rate < 10/sec) but let them run
  // CONCURRENTLY — so all ~14 finish in ~1.5s instead of ~7s, and the priority
  // items (indices, ATM) — fired first — land within ~1s of the buffer.
  const jobs = [];
  for (const t of targets) {
    jobs.push(
      (async () => {
        const candles = await fetchFy(t.fy, from, now, key, tk, t.oi);
        if (candles.length) { bars += await upsert(t.id, candles); ok++; }
      })(),
    );
    await sleep(gap);
  }
  await Promise.all(jobs);
  // refresh rollups over today so 5m/15m/... reflect the confirmed 1m
  try {
    const day = istYmd();
    await pool.query(
      `SELECT refresh_rollups(($1||' 00:00:00+05:30')::timestamptz, (($1::date + 1)||' 00:00:00+05:30')::timestamptz)`,
      [day]);
  } catch (e) { log('rollup refresh skipped', { err: e.message }); }
  log('cycle done', { targets: targets.length, with_data: ok, bars, cycle_ms: Date.now() - t0 });
}

// Fire ~DELAY_MS after each minute boundary, during market hours.
function schedule() {
  const now = Date.now();
  const next = Math.ceil(now / 60000) * 60000 + DELAY_MS;
  setTimeout(async () => {
    if (inMarket()) { try { await cycle(); } catch (e) { log('cycle error', { err: e.message }); } }
    schedule();
  }, next - now);
}

log('confirm service starting', { underlyings: UNDERLYINGS.map((u) => u.name), band: BAND, delay_ms: DELAY_MS, window_min: WINDOW_MIN });
schedule();
process.on('SIGTERM', () => process.exit(0));
process.on('SIGINT', () => process.exit(0));
