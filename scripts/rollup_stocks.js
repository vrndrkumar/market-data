#!/usr/bin/env node
/*
 * Populate the stock rollup tables (30m/1h/4h/1d) from the 15-minute base
 * (stock_candles_15m), month by month. Idempotent (UPSERT). Run after the
 * stock 15m backfill, and again after each EOD 15m top-up.
 *
 * Usage:
 *   node scripts/rollup_stocks.js                    # full stock_candles_15m history
 *   node scripts/rollup_stocks.js --from 2020-01-01 --to 2026-07-11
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
    const { rows } = await pool.query('SELECT min(bucket_start) mn, max(bucket_start) mx FROM stock_candles_15m');
    if (!rows[0].mn) { log('nothing to roll up (stock_candles_15m empty)'); await pool.end(); return; }
    from = from || new Date(rows[0].mn);
    to = to || new Date(new Date(rows[0].mx).getTime() + 86400000);
  }

  const t0 = Date.now();
  log('stock rollup start', { from: from.toISOString(), to: to.toISOString() });

  let chunk = 0;
  for (let s = monthStart(from); s < to; s = nextMonth(s)) {
    const e = nextMonth(s) < to ? nextMonth(s) : to;
    await pool.query('SELECT refresh_stock_rollups($1, $2)', [s.toISOString(), e.toISOString()]);
    chunk++;
    log('stock rollup chunk', { chunk, from: s.toISOString().slice(0, 10), to: e.toISOString().slice(0, 10) });
  }

  const tables = ['stock_candles_15m', 'stock_candles_30m', 'stock_candles_60m', 'stock_candles_240m', 'stock_candles_1d'];
  const counts = {};
  for (const tbl of tables) {
    const { rows } = await pool.query(`SELECT count(*)::bigint AS c FROM ${tbl}`);
    counts[tbl] = Number(rows[0].c);
  }
  log('stock rollup complete', { chunks: chunk, minutes: ((Date.now() - t0) / 60000).toFixed(1), counts });

  await pool.end();
}

main().catch((e) => { log('stock rollup fatal', { err: e.message }); pool.end().finally(() => process.exit(1)); });
