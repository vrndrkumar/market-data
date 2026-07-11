#!/usr/bin/env node
/*
 * One-time (and re-runnable) populate of the materialized rollup tables
 * (candles_5m/15m/30m/60m/240m/1d) from candles_1m history, month by month.
 * Idempotent — refresh_rollups() UPSERTs, so re-running is safe.
 *
 * Usage:
 *   node scripts/rollup.js                       # full candles_1m history
 *   node scripts/rollup.js --from 2020-01-01 --to 2026-07-11
 */
import 'dotenv/config';
import pg from 'pg';

const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : d; };
const log = (msg, extra) => console.log(JSON.stringify({ t: new Date().toISOString(), msg, ...(extra || {}) }));

const pool = new pg.Pool({
  host: process.env.PGHOST, port: Number(process.env.PGPORT || 5432),
  database: process.env.PGDATABASE, user: process.env.PGUSER, password: process.env.PGPASSWORD, max: 2,
});

const monthStart = (d) => new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1));
const nextMonth = (d) => new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1));

async function main() {
  let from = arg('from') ? new Date(`${arg('from')}T00:00:00Z`) : null;
  let to = arg('to') ? new Date(`${arg('to')}T00:00:00Z`) : null;

  if (!from || !to) {
    const { rows } = await pool.query('SELECT min(bucket_start) mn, max(bucket_start) mx FROM candles_1m');
    if (!rows[0].mn) { log('nothing to roll up (candles_1m empty)'); await pool.end(); return; }
    from = from || new Date(rows[0].mn);
    to = to || new Date(new Date(rows[0].mx).getTime() + 86400000); // inclusive of last day
  }

  const t0 = Date.now();
  log('rollup populate start', { from: from.toISOString(), to: to.toISOString() });

  let chunk = 0;
  for (let s = monthStart(from); s < to; s = nextMonth(s)) {
    const e = nextMonth(s) < to ? nextMonth(s) : to;
    await pool.query('SELECT refresh_rollups($1, $2)', [s.toISOString(), e.toISOString()]);
    chunk++;
    log('rollup chunk', { chunk, from: s.toISOString().slice(0, 10), to: e.toISOString().slice(0, 10) });
  }

  // Report row counts per rollup table.
  const tables = ['candles_5m', 'candles_15m', 'candles_30m', 'candles_60m', 'candles_240m', 'candles_1d'];
  const counts = {};
  for (const tbl of tables) {
    const { rows } = await pool.query(`SELECT count(*)::bigint AS c FROM ${tbl}`);
    counts[tbl] = Number(rows[0].c);
  }
  log('rollup populate complete', { chunks: chunk, minutes: ((Date.now() - t0) / 60000).toFixed(1), counts });

  await pool.end();
}

main().catch((e) => { log('rollup fatal', { err: e.message }); pool.end().finally(() => process.exit(1)); });
