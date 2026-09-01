#!/usr/bin/env node
/*
 * Per-minute option-chain capture service (long-running).
 *
 * Aligned to the MARKET CLOCK (09:15:00, 09:16:00, …), weekdays only, from
 * SESSION_START to SESSION_END (default 09:15–15:40 IST). Each minute, for every
 * underlying × every remaining expiry, it calls Fyers `options-chain-v3`
 * (greeks=1) and upserts a full snapshot into:
 *   - option_chain_1m            (per option: ltp, bid/ask, oi, oi_change, volume, greeks)
 *   - option_chain_underlying_1m (per underlying: index spot, futures px, India VIX)
 *
 * This captures what OHLC candles cannot reconstruct after the fact: greeks
 * (delta/gamma/theta/vega/iv), open interest + OI change, and bid/ask — giving a
 * complete option chain the simulator can serve for any past minute.
 *
 * Env:
 *   CHAIN_STRIKECOUNT (50)   strikes each side of ATM (full chain ≈ ATM±50)
 *   CHAIN_EXPIRY_MODE (smart) 'smart' = current+next month ALL expiries, then
 *                            only quarter-end monthlies (Mar/Jun/Sep/Dec);
 *                            'all' = every remaining expiry.
 *   CHAIN_MAX_MONTHS (0)     drop expiries beyond N months out (0 = no horizon;
 *                            e.g. 12 removes the deep 2028–2030 quarterly tail).
 *   CHAIN_MAX_EXPIRIES (0)   extra hard cap per underlying after filtering (0 = none)
 *   CHAIN_GAP_MS (200)       spacing between Fyers calls (rate-limit friendly)
 *   CHAIN_RETRIES (2)        per-call retries on 429/5xx
 *   FYERS_API_KEY / fyers.json, PG*, MySQL (token via fyers_auth)
 */
import 'dotenv/config';
import fs from 'node:fs';
import { pool, query } from '../src/db.js';
import { getInstrumentId } from '../src/instruments.js';
import { getAccessToken } from '../src/fyers_auth.js';
import { config } from '../src/config.js';
import { isTradingDay } from '../src/session.js';
import { log } from '../src/logger.js';

const CHAIN_URL = 'https://api-t1.fyers.in/data/options-chain-v3';
// Chain capture uses its own Fyers account (separate rate-limit bucket).
// Falls back to the shared FYERS_* creds if the CHAIN_FYERS_* ones aren't set.
const CHAIN_USER_ID = Number(process.env.CHAIN_FYERS_USER_ID || process.env.FYERS_USER_ID || 32);
const STRIKECOUNT = Number(process.env.CHAIN_STRIKECOUNT || 50);
const EXPIRY_MODE = (process.env.CHAIN_EXPIRY_MODE || 'smart').toLowerCase();
const MAX_EXPIRIES = Number(process.env.CHAIN_MAX_EXPIRIES || 0); // extra hard cap, 0 = none
const MAX_MONTHS = Number(process.env.CHAIN_MAX_MONTHS || 0);     // drop expiries beyond N months out, 0 = no horizon
const QUARTER_MONTHS = new Set([3, 6, 9, 12]);
const GAP_MS = Number(process.env.CHAIN_GAP_MS || 200);
const RETRIES = Number(process.env.CHAIN_RETRIES || 2);
const CONFIG = process.env.FYERS_CONFIG || 'fyers.json';

// All known underlyings -> Fyers index symbol. CHAIN_UNDERLYINGS selects which
// to capture (comma-separated); default = NIFTY, BANKNIFTY, SENSEX.
const ALL_UNDERLYINGS = {
  NIFTY: 'NSE:NIFTY50-INDEX',
  BANKNIFTY: 'NSE:NIFTYBANK-INDEX',
  FINNIFTY: 'NSE:FINNIFTY-INDEX',
  MIDCPNIFTY: 'NSE:MIDCPNIFTY-INDEX',
  SENSEX: 'BSE:SENSEX-INDEX',
  BANKEX: 'BSE:BANKEX-INDEX',
};
const UNDERLYINGS = String(process.env.CHAIN_UNDERLYINGS || 'NIFTY,BANKNIFTY,SENSEX')
  .split(',').map((s) => s.trim().toUpperCase()).filter((n) => ALL_UNDERLYINGS[n])
  .map((n) => ({ name: n, fyIndex: ALL_UNDERLYINGS[n] }));
const MON = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'];

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Choose which expiries to capture from Fyers' expiryData list.
//   smart: current calendar month + next month => ALL expiries (weekly+monthly);
//          any expiry beyond that => only quarter-end monthlies (Mar/Jun/Sep/Dec).
//   all:   every remaining expiry.
function selectExpiries(list) {
  let out = list;
  if (EXPIRY_MODE === 'smart') {
    const p = new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit' })
      .formatToParts(new Date());
    const cy = Number(p.find((x) => x.type === 'year').value);
    const cm = Number(p.find((x) => x.type === 'month').value);
    let ny = cy, nm = cm + 1; if (nm > 12) { nm = 1; ny += 1; }
    out = list.filter((e) => {
      const [, mm, yyyy] = String(e.date).split('-').map(Number); // date = DD-MM-YYYY
      if ((yyyy === cy && mm === cm) || (yyyy === ny && mm === nm)) return true; // this + next month: all
      return e.expiry_flag === 'M' && QUARTER_MONTHS.has(mm);                    // beyond: quarterly monthly only
    });
    // Optional horizon: drop expiries more than MAX_MONTHS out (cuts the deep,
    // illiquid 2028–2030 quarterly tail).
    if (MAX_MONTHS > 0) {
      const horizon = new Date(); horizon.setMonth(horizon.getMonth() + MAX_MONTHS);
      out = out.filter((e) => {
        const [dd, mm, yyyy] = String(e.date).split('-').map(Number);
        return new Date(yyyy, mm - 1, dd) <= horizon;
      });
    }
  }
  if (MAX_EXPIRIES > 0) out = out.slice(0, MAX_EXPIRIES);
  return out;
}

// ---- credentials (apiKey static, token cached per day) ----------------------
function apiKey() {
  let k = process.env.CHAIN_FYERS_API_KEY || process.env.FYERS_API_KEY;
  if (!k && fs.existsSync(CONFIG)) { try { k = JSON.parse(fs.readFileSync(CONFIG, 'utf8')).apiKey; } catch {} }
  return k;
}
const istYmd = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date());
let tok = { v: null, day: null };
async function token() {
  const day = istYmd();
  // Chain account token: env override, else fetched for CHAIN_USER_ID from MySQL.
  if (tok.day !== day || !tok.v) tok = { v: process.env.CHAIN_FYERS_ACCESS_TOKEN || (await getAccessToken(CHAIN_USER_ID)), day };
  return tok.v;
}

// ---- market window (IST) ----------------------------------------------------
const toMin = (hhmm) => { const [h, m] = hhmm.split(':').map(Number); return h * 60 + m; };
const OPEN_MIN = toMin(config.session.start);   // 555
const CLOSE_MIN = toMin(config.session.end);    // 940 (15:40)
function istMinutes() {
  const p = new Intl.DateTimeFormat('en-GB', { timeZone: 'Asia/Kolkata', hour: '2-digit', minute: '2-digit', hour12: false }).formatToParts(new Date());
  return Number(p.find((x) => x.type === 'hour').value) * 60 + Number(p.find((x) => x.type === 'minute').value);
}
const inMarket = () => isTradingDay() && (() => { const t = istMinutes(); return t >= OPEN_MIN && t <= CLOSE_MIN; })();

// ---- Fyers options-chain-v3 fetch ------------------------------------------
async function fetchChain(fyIndex, strikecount, expiryTs, key, tk) {
  const url = new URL(CHAIN_URL);
  url.searchParams.set('symbol', fyIndex);
  url.searchParams.set('strikecount', String(strikecount));
  url.searchParams.set('greeks', '1');
  if (expiryTs) url.searchParams.set('expiry', String(expiryTs));
  for (let attempt = 0; attempt <= RETRIES; attempt++) {
    try {
      const res = await fetch(url, {
        headers: {
          Authorization: `${key}:${tk}`,
          'User-Agent': process.env.FYERS_USER_AGENT || 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36',
          Accept: 'application/json',
        },
      });
      const body = await res.json().catch(() => ({}));
      if (res.status === 200 && (body.s === 'ok' || body.code === 200)) return body.data || null;
      if (res.status === 429 || res.status >= 500) { await sleep(500); continue; }
      return null; // other error -> skip
    } catch { await sleep(500); }
  }
  return null;
}

// ---- persistence ------------------------------------------------------------
async function upsertUnderlying(underlying, bucketIso, spot, fut, vix) {
  await query(
    `INSERT INTO option_chain_underlying_1m (underlying, bucket_start, spot, fut_price, india_vix)
     VALUES ($1, $2, $3, $4, $5)
     ON CONFLICT (underlying, bucket_start) DO UPDATE SET
       spot=EXCLUDED.spot, fut_price=EXCLUDED.fut_price, india_vix=EXCLUDED.india_vix, updated_at=now()`,
    [underlying, bucketIso, spot, fut, vix],
  );
}

async function upsertSnapshots(bucketIso, rows) {
  if (!rows.length) return 0;
  const cols = { id: [], ltp: [], bid: [], ask: [], oi: [], prevOi: [], oich: [], vol: [], delta: [], gamma: [], theta: [], vega: [], iv: [] };
  for (const r of rows) {
    cols.id.push(r.id); cols.ltp.push(r.ltp); cols.bid.push(r.bid); cols.ask.push(r.ask);
    cols.oi.push(r.oi); cols.prevOi.push(r.prevOi); cols.oich.push(r.oich); cols.vol.push(r.vol);
    cols.delta.push(r.delta); cols.gamma.push(r.gamma); cols.theta.push(r.theta); cols.vega.push(r.vega); cols.iv.push(r.iv);
  }
  const res = await query(
    `INSERT INTO option_chain_1m
       (instrument_id, bucket_start, ltp, bid, ask, oi, prev_oi, oi_change, volume, delta, gamma, theta, vega, iv)
     SELECT id, $2::timestamptz, ltp, bid, ask, oi, prev_oi, oich, vol, delta, gamma, theta, vega, iv
       FROM unnest($1::bigint[], $3::float8[], $4::float8[], $5::float8[], $6::bigint[], $7::bigint[],
                   $8::bigint[], $9::bigint[], $10::float8[], $11::float8[], $12::float8[], $13::float8[], $14::float8[])
         AS t(id, ltp, bid, ask, oi, prev_oi, oich, vol, delta, gamma, theta, vega, iv)
     ON CONFLICT (instrument_id, bucket_start) DO UPDATE SET
       ltp=EXCLUDED.ltp, bid=EXCLUDED.bid, ask=EXCLUDED.ask, oi=EXCLUDED.oi, prev_oi=EXCLUDED.prev_oi,
       oi_change=EXCLUDED.oi_change, volume=EXCLUDED.volume, delta=EXCLUDED.delta, gamma=EXCLUDED.gamma,
       theta=EXCLUDED.theta, vega=EXCLUDED.vega, iv=EXCLUDED.iv, updated_at=now()`,
    [cols.id, bucketIso, cols.ltp, cols.bid, cols.ask, cols.oi, cols.prevOi, cols.oich, cols.vol,
      cols.delta, cols.gamma, cols.theta, cols.vega, cols.iv],
  );
  return res.rowCount;
}

const num = (v) => (v == null || v === '' || !Number.isFinite(Number(v)) ? null : Number(v));
const int = (v) => (v == null || !Number.isFinite(Number(v)) ? null : Math.round(Number(v)));

// Process one expiry's chain payload for an underlying.
async function processChain(underlying, expiry, data, bucketIso, writeUnderlying) {
  if (!data || !Array.isArray(data.optionsChain)) return 0;
  const [dd, mm, yyyy] = String(expiry.date).split('-'); // "24-03-2026"
  const expTok = `${dd}${MON[Number(mm) - 1]}${yyyy.slice(2)}`;       // 24MAR26
  const expIso = `${yyyy}-${mm}-${dd}`;                               // 2026-03-24

  if (writeUnderlying) {
    const idx = data.optionsChain.find((o) => o.option_type === '' || o.strike_price === -1);
    const vix = data.indiavixData ? num(data.indiavixData.ltp) : null;
    await upsertUnderlying(underlying, bucketIso, idx ? num(idx.ltp) : null, idx ? num(idx.fp) : null, vix);
  }

  const rows = [];
  for (const o of data.optionsChain) {
    if (o.option_type !== 'CE' && o.option_type !== 'PE') continue;
    const strike = num(o.strike_price);
    if (strike == null || strike <= 0) continue;
    const internal = `${underlying}_${expTok}_${o.option_type}_${strike}`;
    const id = await getInstrumentId({
      symbol: internal, instrument_type: 'OPTION', underlying,
      expiry: expIso, option_type: o.option_type, strike, display_name: internal,
    });
    rows.push({
      id, ltp: num(o.ltp), bid: num(o.bid), ask: num(o.ask),
      oi: int(o.oi), prevOi: int(o.prev_oi), oich: int(o.oich), vol: int(o.volume),
      delta: num(o.greeks?.delta), gamma: num(o.greeks?.gamma), theta: num(o.greeks?.theta),
      vega: num(o.greeks?.vega), iv: num(o.greeks?.iv),
    });
  }
  return upsertSnapshots(bucketIso, rows);
}

// ---- one full capture cycle -------------------------------------------------
let running = false;
async function cycle() {
  if (running) { log.warn('chain cycle overlap; skipping'); return; }
  running = true;
  const key = apiKey();
  if (!key) { log.warn('chain: no apiKey'); running = false; return; }
  const tk = await token();
  const bucketIso = new Date(Math.floor(Date.now() / 60000) * 60000).toISOString(); // this minute
  const t0 = Date.now();
  let calls = 0, snaps = 0, expiriesSeen = 0, expiriesWithData = 0;

  for (const u of UNDERLYINGS) {
    // Default call (no expiry) returns the NEAREST expiry's full chain AND the
    // expiryData list. This works even after hours, so we always get the nearest.
    const meta = await fetchChain(u.fyIndex, STRIKECOUNT, null, key, tk); calls++;
    await sleep(GAP_MS);
    if (!meta || !Array.isArray(meta.expiryData) || !meta.expiryData.length) {
      log.warn('chain: no expiryData', { u: u.name }); continue;
    }
    const selected = selectExpiries(meta.expiryData);
    expiriesSeen += selected.length;
    const nearest = meta.expiryData[0];

    // Nearest expiry: use the default response we already have.
    if (selected.some((e) => e.expiry === nearest.expiry)) {
      const n = await processChain(u.name, nearest, meta, bucketIso, true);
      snaps += n; if (n > 0) expiriesWithData++;
    }
    // Other selected expiries: fetch each with the expiry param.
    for (const e of selected) {
      if (e.expiry === nearest.expiry) continue;
      const data = await fetchChain(u.fyIndex, STRIKECOUNT, e.expiry, key, tk); calls++;
      if (data) { const n = await processChain(u.name, e, data, bucketIso, false); snaps += n; if (n > 0) expiriesWithData++; }
      await sleep(GAP_MS);
    }
  }

  log.info('chain cycle done', {
    at: bucketIso, calls, expiries: expiriesSeen, expiries_with_data: expiriesWithData,
    snapshots: snaps, ms: Date.now() - t0,
  });
  running = false;
}

// ---- scheduler: fire a few seconds after each minute boundary ---------------
const DELAY_MS = Number(process.env.CHAIN_DELAY_MS || 3000);
function schedule() {
  const now = Date.now();
  const next = Math.ceil(now / 60000) * 60000 + DELAY_MS;
  setTimeout(async () => {
    if (inMarket()) { try { await cycle(); } catch (e) { log.error('chain cycle error', { err: e.message }); } }
    schedule();
  }, next - now);
}

// --once : run a single cycle immediately (ignores the market-hours gate) and
// exit. Handy for smoke-testing the pipeline outside market hours.
if (process.argv.includes('--once')) {
  log.info('chain: --once run (ignoring market-hours gate)', {
    strikecount: STRIKECOUNT, expiry_mode: EXPIRY_MODE, max_months: MAX_MONTHS || 'none',
  });
  cycle()
    .then(() => pool.end())
    .then(() => process.exit(0))
    .catch((e) => { log.error('chain once failed', { err: e.message }); process.exit(1); });
} else {
  log.info('chain service starting', {
    fyers_user: CHAIN_USER_ID, api_key: apiKey(),
    underlyings: UNDERLYINGS.map((u) => u.name), strikecount: STRIKECOUNT,
    expiry_mode: EXPIRY_MODE, max_months: MAX_MONTHS || 'none', max_expiries: MAX_EXPIRIES || 'none',
    window: `${config.session.start}-${config.session.end} IST`,
  });
  schedule();
  // Don't let a stray error kill the long-running capture loop.
  process.on('uncaughtException', (e) => { running = false; log.error('chain uncaughtException', { err: e.message }); });
  process.on('unhandledRejection', (e) => { running = false; log.error('chain unhandledRejection', { err: e && e.message }); });
  process.on('SIGTERM', () => pool.end().finally(() => process.exit(0)));
  process.on('SIGINT', () => pool.end().finally(() => process.exit(0)));
}
