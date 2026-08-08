#!/usr/bin/env node
/*
 * EOD index + option backfill (Fyers native 1-minute).
 * After close, pulls Fyers 1m for the day and UPSERTs into candles_1m so the
 * day's data is authoritative and complete (indices get real volume; options
 * get OI), then rebuilds the rollups. Fills any gaps left by the live feed.
 *
 * Scope is DATA-DRIVEN from the instruments the live option-chain feed registered:
 *   - underlyings = distinct OPTION underlyings with a not-yet-expired expiry
 *   - for each remaining expiry, ATM +/- BAND strikes (default 20)
 *   - strike-step is inferred from the actual strike spacing per underlying
 *   - ATM = round(index close / step) * step
 *
 * Usage:
 *   node scripts/eod_backfill.js [--date yyyy-mm-dd] [--band 20] [--config fyers.json] [--dry-run]
 * Default date = today (IST). Auth token is read from MySQL (src/fyers_auth.js).
 */
import 'dotenv/config';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import pg from 'pg';
import { getAccessToken } from '../src/fyers_auth.js';

const __dir = dirname(fileURLToPath(import.meta.url));
const BACKFILL = join(__dir, 'fyers_backfill.js');

const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : d; };
const flag = (n) => process.argv.includes(`--${n}`);

const istYmd = (d) => new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit' }).format(d);
const date = arg('date', istYmd(new Date()));
const band = Number(arg('band', 20));
const config = arg('config', 'fyers.json');
const dryRun = flag('dry-run');

const log = (msg, extra) => console.log(JSON.stringify({ t: new Date().toISOString(), msg, ...(extra || {}) }));
let ACCESS_TOKEN = '';

const pool = new pg.Pool({
  host: process.env.PGHOST, port: Number(process.env.PGPORT || 5432),
  database: process.env.PGDATABASE, user: process.env.PGUSER, password: process.env.PGPASSWORD, max: 2,
});

function runBackfill(symbol, extra = []) {
  const res = spawnSync(
    process.execPath,
    [BACKFILL, '--symbol', symbol, '--from', date, '--to', date, '--resolution', '1', ...extra, '--config', config],
    { encoding: 'utf8', env: { ...process.env, FYERS_ACCESS_TOKEN: ACCESS_TOKEN } },
  );
  const out = (res.stdout || '') + (res.stderr || '');
  let downloaded = 0, upserted = 0;
  const line = out.split('\n').find((l) => l.includes('"msg":"backfill complete"'));
  if (line) { try { const j = JSON.parse(line); downloaded = j.downloaded; upserted = j.upserted; } catch {} }
  return { status: res.status ?? 1, downloaded, upserted, out };
}

// infer strike step = smallest positive gap between distinct sorted strikes
function inferStep(strikes) {
  const s = [...new Set(strikes)].sort((a, b) => a - b);
  let step = Infinity;
  for (let i = 1; i < s.length; i++) { const d = s[i] - s[i - 1]; if (d > 0 && d < step) step = d; }
  return Number.isFinite(step) ? step : 50;
}

async function main() {
  ACCESS_TOKEN = await getAccessToken();
  log('eod backfill start', { date, band, dryRun, token_len: ACCESS_TOKEN.length });

  // 1) remaining-expiry option instruments (registered by the live feed)
  const { rows: opts } = await pool.query(
    `SELECT symbol, underlying, strike FROM instruments
      WHERE instrument_type = 'OPTION' AND expiry >= $1::date AND strike IS NOT NULL`,
    [date],
  );

  const byU = new Map(); // underlying -> { strikes:Set, rows:[] }
  for (const r of opts) {
    if (!byU.has(r.underlying)) byU.set(r.underlying, { strikes: [], rows: [] });
    const u = byU.get(r.underlying);
    u.strikes.push(Number(r.strike));
    u.rows.push(r);
  }

  const underlyings = [...byU.keys()];
  const plan = [];
  const optionSymbols = [];
  for (const und of underlyings) {
    const u = byU.get(und);
    const step = inferStep(u.strikes);
    const { rows: cr } = await pool.query(
      `SELECT close FROM candles_1m c JOIN instruments i USING (instrument_id)
        WHERE i.symbol = $1 AND c.bucket_start < ($2::date + 1) ORDER BY c.bucket_start DESC LIMIT 1`,
      [`INDEX_${und}`, date],
    );
    const close = cr.length ? Number(cr[0].close) : null;
    if (close == null) { log('skip underlying (no index close)', { und }); continue; }
    const atm = Math.round(close / step) * step;
    const picked = u.rows.filter((r) => Math.abs(Number(r.strike) - atm) <= band * step);
    const syms = [...new Set(picked.map((r) => r.symbol))];
    optionSymbols.push(...syms);
    plan.push({ underlying: und, step, close, atm, band, strike_range: `${atm - band * step}..${atm + band * step}`, contracts: syms.length });
  }

  plan.forEach((p) => log('plan', p));
  log('universe', { indices: underlyings.length, option_contracts: optionSymbols.length });

  if (dryRun) { log('dry-run complete (no API/DB writes)'); await pool.end(); return; }

  const t0 = Date.now();
  let idxOk = 0, idxFail = 0;
  // 2) indices (native Fyers 1m -> accurate + volume)
  for (const und of underlyings) {
    const r = runBackfill(und); // 'NIFTY' -> INDEX_NIFTY, overwrite
    if (r.status === 0) { idxOk++; log('index done', { und, downloaded: r.downloaded, upserted: r.upserted }); }
    else { idxFail++; log('index failed', { und, tail: r.out.trim().split('\n').slice(-1)[0] }); }
  }

  // 3) options (Fyers 1m + OI)
  let done = 0, ok = 0, withData = 0, failed = 0, consec = 0, totDl = 0, totUp = 0;
  for (const sym of optionSymbols) {
    const r = runBackfill(sym, ['--oi']);
    done++;
    if (r.status === 0) { ok++; consec = 0; totDl += r.downloaded; totUp += r.upserted; if (r.downloaded > 0) withData++; }
    else {
      failed++; consec++;
      log('option failed', { symbol: sym, tail: r.out.trim().split('\n').slice(-1)[0] });
      if (consec >= 15) { log('aborting: 15 consecutive failures (token/systemic)', { done }); process.exit(1); }
    }
    if (done % 50 === 0) log('progress', { done, of: optionSymbols.length, ok, with_data: withData, failed });
  }

  // 4) rebuild rollups for the day (5m/15m/30m/1h/4h)
  const from = `${date}T00:00:00+05:30`;
  const to = `${istYmd(new Date(new Date(`${date}T00:00:00+05:30`).getTime() + 86400000))}T00:00:00+05:30`;
  await pool.query('SELECT refresh_rollups($1, $2)', [from, to]);
  await pool.end();

  log('eod backfill complete', {
    date, indices: `${idxOk}/${underlyings.length}`,
    option_contracts: optionSymbols.length, options_ok: ok, with_data: withData, empty: ok - withData, failed,
    downloaded: totDl, upserted: totUp, minutes: ((Date.now() - t0) / 60000).toFixed(1),
  });
  process.exit(idxFail + failed > 0 ? 1 : 0);
}

main().catch((e) => { log('eod backfill fatal', { err: e.message }); pool.end().finally(() => process.exit(1)); });
