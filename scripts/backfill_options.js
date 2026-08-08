#!/usr/bin/env node
/*
 * Option-chain backfill driver.
 * Enumerates option contracts (expiry x strike x CE/PE) around the money and
 * backfills each by invoking fyers_backfill.js (with --oi). ATM is auto-detected
 * from the index close already stored in candles_1m, so no manual spot input.
 *
 * Scope is defined in UNIVERSE below (July 2026: NIFTY & SENSEX weeklies,
 * BANKNIFTY monthly). Sequential + continue-on-error + resumable (each contract
 * uses the backfill's gap-aware resume). Far/illiquid strikes simply return
 * no_data and are logged as 0.
 *
 * Usage:
 *   node scripts/backfill_options.js [--band 50] [--from yyyy-mm-dd] [--to yyyy-mm-dd]
 *                                    [--resolution 1] [--config fyers.json] [--dry-run]
 * Defaults: band=50, to=yesterday(IST), from=to-60d, resolution=1.
 */
import 'dotenv/config';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import pg from 'pg';
import { getAccessToken } from '../src/fyers_auth.js';

const __dir = dirname(fileURLToPath(import.meta.url));
const BACKFILL = join(__dir, 'fyers_backfill.js');
let ACCESS_TOKEN = ''; // fetched once from MySQL, passed to every worker

// ---- scope ------------------------------------------------------------------
const UNIVERSE = {
  NIFTY:     { indexSymbol: 'INDEX_NIFTY',     step: 50,  expiries: ['07JUL26', '14JUL26', '21JUL26', '28JUL26'] },
  SENSEX:    { indexSymbol: 'INDEX_SENSEX',    step: 100, expiries: ['02JUL26', '09JUL26', '16JUL26', '23JUL26', '30JUL26'] },
  BANKNIFTY: { indexSymbol: 'INDEX_BANKNIFTY', step: 100, expiries: ['28JUL26'] },
};

// ---- args -------------------------------------------------------------------
const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : d; };
const flag = (n) => process.argv.includes(`--${n}`);

const band = Number(arg('band', 50));
const resolution = arg('resolution', '1');
const config = arg('config', 'fyers.json');
const dryRun = flag('dry-run');

const istDate = (d) => new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit' }).format(d);
const yesterday = istDate(new Date(Date.now() - 86400000));
const to = arg('to', yesterday);
const from = arg('from', istDate(new Date(new Date(`${to}T00:00:00+05:30`).getTime() - 60 * 86400000)));

const log = (msg, extra) => console.log(JSON.stringify({ t: new Date().toISOString(), msg, ...(extra || {}) }));

const pool = new pg.Pool({
  host: process.env.PGHOST, port: Number(process.env.PGPORT || 5432),
  database: process.env.PGDATABASE, user: process.env.PGUSER, password: process.env.PGPASSWORD, max: 2,
});

async function atmFor(indexSymbol, step) {
  const { rows } = await pool.query(
    `SELECT close FROM candles_1m c JOIN instruments i USING (instrument_id)
      WHERE i.symbol = $1 AND c.bucket_start <= $2
      ORDER BY c.bucket_start DESC LIMIT 1`,
    [indexSymbol, `${to}T23:59:59+05:30`],
  );
  if (!rows.length) return null;
  return Math.round(rows[0].close / step) * step;
}

function buildContracts(underlying, u, atm) {
  const strikes = [];
  for (let k = -band; k <= band; k++) strikes.push(atm + k * u.step);
  const out = [];
  for (const exp of u.expiries) {
    for (const strike of strikes) {
      if (strike <= 0) continue;
      for (const type of ['CE', 'PE']) out.push(`${underlying}_${exp}_${type}_${strike}`);
    }
  }
  return out;
}

function runOne(symbol) {
  const res = spawnSync(
    process.execPath,
    [BACKFILL, '--symbol', symbol, '--from', from, '--to', to, '--resolution', resolution, '--oi', '--config', config],
    { encoding: 'utf8', env: { ...process.env, FYERS_ACCESS_TOKEN: ACCESS_TOKEN } },
  );
  const out = (res.stdout || '') + (res.stderr || '');
  let downloaded = 0, upserted = 0;
  const line = out.split('\n').find((l) => l.includes('"msg":"backfill complete"'));
  if (line) { try { const j = JSON.parse(line); downloaded = j.downloaded; upserted = j.upserted; } catch {} }
  return { status: res.status ?? 1, downloaded, upserted, out };
}

async function main() {
  log('option backfill start', { from, to, resolution, band, dryRun });

  // Resolve ATM + contract lists per underlying.
  const plan = [];
  for (const [underlying, u] of Object.entries(UNIVERSE)) {
    const atm = await atmFor(u.indexSymbol, u.step);
    if (atm == null) { log('skip underlying (no index data)', { underlying }); continue; }
    const contracts = buildContracts(underlying, u, atm);
    plan.push({ underlying, atm, step: u.step, expiries: u.expiries.length, contracts });
    log('plan', {
      underlying, atm, step: u.step, expiries: u.expiries.length,
      strikes: 2 * band + 1, contracts: contracts.length,
      strike_range: `${atm - band * u.step}..${atm + band * u.step}`,
    });
  }
  const total = plan.reduce((n, p) => n + p.contracts.length, 0);
  log('universe', { underlyings: plan.length, total_contracts: total });

  if (dryRun) {
    log('dry-run complete (no API/DB writes)');
    await pool.end();
    return;
  }
  await pool.end(); // children open their own connections

  ACCESS_TOKEN = await getAccessToken(); // fresh Fyers token for this run
  log('fyers token loaded', { len: ACCESS_TOKEN.length });

  let done = 0, ok = 0, withData = 0, failed = 0, consecutiveFail = 0;
  let totDl = 0, totUp = 0;
  const t0 = Date.now();
  for (const p of plan) {
    for (const symbol of p.contracts) {
      const r = runOne(symbol);
      done++;
      if (r.status === 0) {
        ok++; consecutiveFail = 0; totDl += r.downloaded; totUp += r.upserted;
        if (r.downloaded > 0) withData++;
      } else {
        failed++; consecutiveFail++;
        log('contract failed', { symbol, status: r.status, tail: r.out.trim().split('\n').slice(-1)[0] });
        if (consecutiveFail >= 15) {
          log('aborting: 15 consecutive failures (likely expired token or systemic issue)', { done, total });
          process.exit(1);
        }
      }
      if (done % 50 === 0 || r.downloaded > 0) {
        log('progress', { done, of: total, symbol, downloaded: r.downloaded, upserted: r.upserted });
      }
    }
  }

  log('option backfill complete', {
    contracts: total, ok, with_data: withData, empty: ok - withData, failed,
    downloaded: totDl, upserted: totUp, minutes: ((Date.now() - t0) / 60000).toFixed(1),
  });
  process.exit(failed > 0 ? 1 : 0);
}

main().catch((e) => { log('driver fatal', { err: e.message }); pool.end().finally(() => process.exit(1)); });
