#!/usr/bin/env node
/*
 * Stock (equity) backfill driver.
 * Reads the active equity list from MySQL (stock_mstr) and backfills each
 * symbol's 15-minute history from Fyers into the stock_candles_* tables, by
 * invoking fyers_backfill.js with --resolution 15 --table-prefix stock_.
 *
 * No live pipeline for stocks — run this at EOD (or once for history).
 * Sequential + continue-on-error + resumable (each symbol uses gap-aware resume).
 *
 * Usage:
 *   node scripts/backfill_stocks.js [--from 2020-01-01] [--to yyyy-mm-dd]
 *                                   [--config fyers.json] [--limit N]
 * Defaults: from=2020-01-01, to=yesterday(IST), resolution=15.
 * MySQL creds come from env: MYSQL_HOST/MYSQL_PORT/MYSQL_DB/MYSQL_USER/MYSQL_PASSWORD.
 */
import 'dotenv/config';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import mysql from 'mysql2/promise';
import pg from 'pg';
import { getAccessToken } from '../src/fyers_auth.js';

const __dir = dirname(fileURLToPath(import.meta.url));
const BACKFILL = join(__dir, 'fyers_backfill.js');
let ACCESS_TOKEN = ''; // fetched once from MySQL, passed to every worker

const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : d; };
const flag = (n) => process.argv.includes(`--${n}`);

const istDate = (d) => new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit' }).format(d);
const from = arg('from', '2020-01-01');
const to = arg('to', istDate(new Date(Date.now() - 86400000)));
const config = arg('config', 'fyers.json');
const limit = arg('limit') ? Number(arg('limit')) : null; // optional cap for testing
const source = arg('source', 'mysql'); // 'mysql' (stock_mstr) | 'instruments' (Postgres)
const zeroData = flag('zero-data');    // instruments source: only equities with no 15m data yet
const RESOLUTION = '15';

const log = (msg, extra) => console.log(JSON.stringify({ t: new Date().toISOString(), msg, ...(extra || {}) }));

// Source symbols straight from the Postgres instruments table (already carry the
// correct suffix, e.g. -BE). Fyers symbol = NSE:<symbol>. Use --zero-data to
// target only equities that still have no 15m history (e.g. after a rename fix).
async function loadFromInstruments() {
  const pool = new pg.Pool({
    host: process.env.PGHOST, port: Number(process.env.PGPORT || 5432),
    database: process.env.PGDATABASE, user: process.env.PGUSER, password: process.env.PGPASSWORD, max: 2,
  });
  const zc = zeroData
    ? 'AND NOT EXISTS (SELECT 1 FROM stock_candles_15m c WHERE c.instrument_id = i.instrument_id)'
    : '';
  const { rows } = await pool.query(
    `SELECT symbol FROM instruments i WHERE i.instrument_type = 'EQUITY' ${zc} ORDER BY symbol`,
  );
  await pool.end();
  let syms = rows.map((r) => ({ symbol: String(r.symbol).trim(), exchange: 'NSE' })).filter((r) => r.symbol);
  if (limit) syms = syms.slice(0, limit);
  return syms;
}

async function loadSymbols() {
  if (source === 'instruments') return loadFromInstruments();
  const conn = await mysql.createConnection({
    host: process.env.MYSQL_HOST || '164.52.201.122',
    port: Number(process.env.MYSQL_PORT || 3306),
    user: process.env.MYSQL_USER || 'root',
    password: process.env.MYSQL_PASSWORD || '',
    database: process.env.MYSQL_DB || 'knowingly_trade',
  });
  const [rows] = await conn.query(
    `SELECT symbol_code, exchange FROM stock_mstr
      WHERE is_active = 1 AND category = 'EQUITY' AND symbol_code IS NOT NULL
      ORDER BY symbol_code`,
  );
  await conn.end();
  let syms = rows
    .map((r) => ({ symbol: String(r.symbol_code).trim(), exchange: (r.exchange || 'NSE').trim().toUpperCase() }))
    .filter((r) => r.symbol);
  if (limit) syms = syms.slice(0, limit);
  return syms;
}

function runOne(symbol, exchange) {
  // symbol_code already carries the -EQ suffix (e.g. 20MICRONS-EQ), so the Fyers
  // symbol is just <exchange>:<symbol_code>. Pass it explicitly and store under
  // the symbol_code as-is (matches the stock_mstr key).
  const fySymbol = `${exchange}:${symbol}`;
  const cmd = [BACKFILL, '--symbol', symbol, '--fy-symbol', fySymbol, '--from', from, '--to', to,
    '--resolution', RESOLUTION, '--table-prefix', 'stock_', '--config', config];
  const res = spawnSync(process.execPath, cmd, {
    encoding: 'utf8', env: { ...process.env, FYERS_ACCESS_TOKEN: ACCESS_TOKEN },
  });
  const out = (res.stdout || '') + (res.stderr || '');
  let downloaded = 0, upserted = 0;
  const line = out.split('\n').find((l) => l.includes('"msg":"backfill complete"'));
  if (line) { try { const j = JSON.parse(line); downloaded = j.downloaded; upserted = j.upserted; } catch {} }
  return { status: res.status ?? 1, downloaded, upserted, out };
}

async function main() {
  const symbols = await loadSymbols();
  ACCESS_TOKEN = await getAccessToken(); // fresh Fyers token for this run
  log('stock backfill start', { symbols: symbols.length, from, to, resolution: RESOLUTION, token_len: ACCESS_TOKEN.length });

  let done = 0, ok = 0, withData = 0, failed = 0, consecutiveFail = 0, totDl = 0, totUp = 0;
  const t0 = Date.now();
  for (const { symbol, exchange } of symbols) {
    const r = runOne(symbol, exchange);
    done++;
    if (r.status === 0) {
      ok++; consecutiveFail = 0; totDl += r.downloaded; totUp += r.upserted;
      if (r.downloaded > 0) withData++;
    } else {
      failed++; consecutiveFail++;
      log('stock failed', { symbol, exchange, status: r.status, tail: r.out.trim().split('\n').slice(-1)[0] });
      if (consecutiveFail >= 15) {
        log('aborting: 15 consecutive failures (likely expired token or systemic issue)', { done, total: symbols.length });
        process.exit(1);
      }
    }
    if (done % 25 === 0) {
      log('progress', { done, of: symbols.length, ok, with_data: withData, failed, elapsed_min: ((Date.now() - t0) / 60000).toFixed(1) });
    }
  }

  log('stock backfill complete', {
    symbols: symbols.length, ok, with_data: withData, empty: ok - withData, failed,
    downloaded: totDl, upserted: totUp, minutes: ((Date.now() - t0) / 60000).toFixed(1),
  });
  process.exit(failed > 0 ? 1 : 0);
}

main().catch((e) => { log('driver fatal', { err: e.message }); process.exit(1); });
