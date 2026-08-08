#!/usr/bin/env node
/*
 * EOD Open-Interest enrichment.
 * The live feed carries no OI, so live-captured option candles have oi = NULL.
 * This job (run after close) finds every option contract that has 1-minute
 * candles for a given date and fills their OI from the Fyers History API by
 * invoking fyers_backfill.js in --oi-only mode (which UPDATEs oi on existing
 * rows without touching OHLCV). Idempotent and re-runnable.
 *
 * Usage:
 *   node scripts/enrich_oi.js [--date yyyy-mm-dd] [--config fyers.json]
 *                             [--resolution 1] [--only-missing]
 *   --date          trading day to enrich (default: today, IST)
 *   --only-missing  only contracts that still have any NULL oi that day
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

function arg(name, def) {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : def;
}
const flag = (name) => process.argv.includes(`--${name}`);

const todayIST = new Intl.DateTimeFormat('en-CA', {
  timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit',
}).format(new Date());

const date = arg('date', todayIST);
const config = arg('config', 'fyers.json');
const resolution = arg('resolution', '1');
const onlyMissing = flag('only-missing');

const log = (msg, extra) =>
  console.log(JSON.stringify({ t: new Date().toISOString(), msg, ...(extra || {}) }));

const pool = new pg.Pool({
  host: process.env.PGHOST, port: Number(process.env.PGPORT || 5432),
  database: process.env.PGDATABASE, user: process.env.PGUSER, password: process.env.PGPASSWORD,
  max: 2,
});

async function main() {
  const from = `${date}T00:00:00+05:30`;
  const to = `${date}T23:59:59+05:30`;

  const { rows } = await pool.query(
    `SELECT DISTINCT i.symbol
       FROM candles_1m c
       JOIN instruments i USING (instrument_id)
      WHERE i.instrument_type = 'OPTION'
        AND c.bucket_start >= $1 AND c.bucket_start <= $2
        ${onlyMissing ? 'AND c.oi IS NULL' : ''}
      ORDER BY i.symbol`,
    [from, to],
  );
  await pool.end();

  const symbols = rows.map((r) => r.symbol);
  ACCESS_TOKEN = await getAccessToken(); // fresh Fyers token for this run
  log('enrich start', { date, resolution, contracts: symbols.length, onlyMissing });

  let ok = 0, failed = 0;
  for (let i = 0; i < symbols.length; i++) {
    const s = symbols[i];
    const res = spawnSync(
      process.execPath,
      [BACKFILL, '--symbol', s, '--from', date, '--to', date,
       '--resolution', resolution, '--oi-only', '--config', config],
      { stdio: 'inherit', env: { ...process.env, FYERS_ACCESS_TOKEN: ACCESS_TOKEN } },
    );
    if (res.status === 0) ok++;
    else { failed++; log('enrich contract failed', { symbol: s, status: res.status }); }
    log('enrich progress', { done: i + 1, of: symbols.length, symbol: s });
  }

  log('enrich complete', { date, contracts: symbols.length, ok, failed });
  process.exit(failed > 0 ? 1 : 0);
}

main().catch((e) => { log('enrich fatal', { err: e.message }); pool.end().finally(() => process.exit(1)); });
