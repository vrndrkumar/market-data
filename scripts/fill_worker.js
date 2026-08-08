#!/usr/bin/env node
/*
 * Manual data-fill worker. Executes one fill_jobs row: resolves the target
 * symbol(s), backfills each via fyers_backfill (retries + continue-on-error),
 * logs every symbol's outcome (ok / no_data / invalid / error) to
 * fill_symbol_log, updates the job summary, and writes a per-job log file.
 *
 * Invoked by the API (POST /fill spawns: node scripts/fill_worker.js --job <id>)
 * or manually. All heavy lifting (token, throttle, chunking, upsert) is reused
 * from fyers_backfill.js.
 *
 * fill_jobs.params (JSON):
 *   { from, to, symbol, resolution?, overwrite?(true), onlyMissing?(false),
 *     options?(false), expiry?("all-remaining"|"current-month"|"DDMONYY"), band?(20) }
 */
import 'dotenv/config';
import fs from 'node:fs';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import pg from 'pg';
import { getAccessToken } from '../src/fyers_auth.js';

const __dir = dirname(fileURLToPath(import.meta.url));
const BACKFILL = join(__dir, 'fyers_backfill.js');
const LOG_DIR = join(__dir, '..', 'logs');

const jobId = Number((() => { const i = process.argv.indexOf('--job'); return i >= 0 ? process.argv[i + 1] : null; })());
if (!jobId) { console.error('usage: fill_worker.js --job <id>'); process.exit(1); }

const CONFIG = process.env.FYERS_CONFIG || 'fyers.json';
const INDEX_UNDS = new Set(['NIFTY', 'BANKNIFTY', 'SENSEX', 'FINNIFTY', 'MIDCPNIFTY', 'BANKEX']);

const pool = new pg.Pool({
  host: process.env.PGHOST, port: Number(process.env.PGPORT || 5432),
  database: process.env.PGDATABASE, user: process.env.PGUSER, password: process.env.PGPASSWORD, max: 3,
});
let LOGF = null;
function jlog(msg, extra) {
  const line = JSON.stringify({ t: new Date().toISOString(), job: jobId, msg, ...(extra || {}) });
  console.log(line);
  if (LOGF) { try { fs.appendFileSync(LOGF, line + '\n'); } catch {} }
}

const istToday = () => new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date());
const MON = { JAN: 1, FEB: 2, MAR: 3, APR: 4, MAY: 5, JUN: 6, JUL: 7, AUG: 8, SEP: 9, OCT: 10, NOV: 11, DEC: 12 };
function ddmonyyToDate(s) { const m = /^(\d{2})([A-Z]{3})(\d{2})$/.exec(s); if (!m) return null; return `20${m[3]}-${String(MON[m[2]]).padStart(2, '0')}-${m[1]}`; }
function inferStep(strikes) {
  const s = [...new Set(strikes)].sort((a, b) => a - b);
  let step = Infinity; for (let i = 1; i < s.length; i++) { const d = s[i] - s[i - 1]; if (d > 0 && d < step) step = d; }
  return Number.isFinite(step) ? step : 50;
}

// Turn the request into a concrete list of { symbol, fySymbol?, resolution, extra[] }.
async function resolveTargets(p) {
  const sym = String(p.symbol || '').trim();
  const band = Number(p.band ?? 20);

  // full option contract
  if (/^[A-Z]+_\d{2}[A-Z]{3}\d{2}_(CE|PE)_\d+/.test(sym)) {
    return [{ symbol: sym, resolution: p.resolution || '1', extra: ['--oi'] }];
  }
  // equity (symbol carries -EQ or :EQ)
  if (/[-:]EQ$/i.test(sym)) {
    const code = sym.replace(/:EQ$/i, '-EQ');
    return [{ symbol: code, fySymbol: `NSE:${code}`, resolution: p.resolution || '15', extra: ['--table-prefix', 'stock_'] }];
  }
  const UND = sym.toUpperCase();
  if (INDEX_UNDS.has(UND)) {
    if (p.options) return enumerateOptions(UND, p, band);           // option chain
    return [{ symbol: UND, resolution: p.resolution || '1', extra: [] }]; // the index itself
  }
  // fallback: treat as NSE equity
  return [{ symbol: sym, fySymbol: `NSE:${sym}-EQ`, resolution: p.resolution || '15', extra: ['--table-prefix', 'stock_'] }];
}

async function enumerateOptions(und, p, band) {
  const today = istToday();
  let where = 'instrument_type = $1 AND underlying = $2 AND strike IS NOT NULL AND expiry >= $3::date';
  const params = ['OPTION', und, today];
  if (p.expiry && p.expiry !== 'all-remaining') {
    if (p.expiry === 'current-month') {
      where += " AND date_trunc('month', expiry) = date_trunc('month', $3::date)";
    } else {
      const d = ddmonyyToDate(p.expiry);
      if (d) { where += ' AND expiry = $4::date'; params.push(d); }
    }
  }
  const { rows } = await pool.query(
    `SELECT symbol, expiry, strike FROM instruments WHERE ${where}`, params,
  );
  if (!rows.length) return [];

  const strikes = rows.map((r) => Number(r.strike));
  const step = inferStep(strikes);
  const { rows: cr } = await pool.query(
    `SELECT close FROM candles_1m c JOIN instruments i USING (instrument_id)
      WHERE i.symbol = $1 ORDER BY c.bucket_start DESC LIMIT 1`, [`INDEX_${und}`],
  );
  if (!cr.length) { jlog('no index close for ATM', { und }); return []; }
  const atm = Math.round(Number(cr[0].close) / step) * step;
  const picked = [...new Set(rows.filter((r) => Math.abs(Number(r.strike) - atm) <= band * step).map((r) => r.symbol))];
  jlog('option enum', { underlying: und, step, atm, band, expiries: new Set(rows.map((r) => String(r.expiry))).size, contracts: picked.length });
  return picked.map((s) => ({ symbol: s, resolution: p.resolution || '1', extra: ['--oi'] }));
}

function runOne(t, p, token) {
  const cmd = [BACKFILL, '--symbol', t.symbol, '--from', p.from, '--to', p.to, '--resolution', t.resolution, ...t.extra, '--config', CONFIG];
  if (t.fySymbol) cmd.push('--fy-symbol', t.fySymbol);
  if (p.onlyMissing || p.overwrite === false) cmd.push('--no-overwrite');
  const res = spawnSync(process.execPath, cmd, { encoding: 'utf8', env: { ...process.env, FYERS_ACCESS_TOKEN: token } });
  const out = (res.stdout || '') + (res.stderr || '');
  let done = null, fatal = null;
  for (const l of out.split('\n')) {
    if (l.includes('"msg":"backfill complete"')) { try { done = JSON.parse(l); } catch {} }
    if (l.includes('"msg":"fatal"') || l.includes('"msg":"ERROR"')) fatal = l;
  }
  if (res.status !== 0 || !done) return { status: 'error', downloaded: 0, upserted: 0, retries: 0, fy: t.fySymbol, error: (fatal || out.trim().split('\n').slice(-1)[0] || 'unknown').slice(0, 500) };
  const status = done.downloaded > 0 ? 'ok' : (done.invalid_symbol ? 'invalid' : 'no_data');
  return { status, downloaded: done.downloaded, upserted: done.upserted, retries: done.retries || 0, fy: done.fyers, error: null };
}

async function main() {
  fs.mkdirSync(LOG_DIR, { recursive: true });
  LOGF = join(LOG_DIR, `fill-${jobId}.log`);

  const { rows } = await pool.query('SELECT params FROM fill_jobs WHERE id = $1', [jobId]);
  if (!rows.length) { console.error('job not found'); process.exit(1); }
  const p = rows[0].params;
  const t0 = Date.now();
  await pool.query("UPDATE fill_jobs SET status='running', started_at=now() WHERE id=$1", [jobId]);
  jlog('fill start', { params: p });

  let token;
  try { token = await getAccessToken(); }
  catch (e) { await pool.query("UPDATE fill_jobs SET status='failed', finished_at=now(), error=$2 WHERE id=$1", [jobId, `token: ${e.message}`]); jlog('token error', { err: e.message }); await pool.end(); process.exit(1); }

  let targets;
  try { targets = await resolveTargets(p); }
  catch (e) { await pool.query("UPDATE fill_jobs SET status='failed', finished_at=now(), error=$2 WHERE id=$1", [jobId, `resolve: ${e.message}`]); jlog('resolve error', { err: e.message }); await pool.end(); process.exit(1); }

  await pool.query('UPDATE fill_jobs SET total=$2 WHERE id=$1', [jobId, targets.length]);
  jlog('targets resolved', { total: targets.length });

  const c = { success: 0, with_data: 0, no_data: 0, invalid: 0, failed: 0, upserted: 0 };
  for (let i = 0; i < targets.length; i++) {
    const t = targets[i];
    const r = runOne(t, p, token);
    if (r.status === 'ok') { c.success++; c.with_data++; c.upserted += r.upserted; }
    else if (r.status === 'no_data') { c.success++; c.no_data++; }
    else if (r.status === 'invalid') { c.invalid++; }
    else { c.failed++; }
    await pool.query(
      `INSERT INTO fill_symbol_log (job_id, symbol, fy_symbol, status, downloaded, upserted, retries, error)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
      [jobId, t.symbol, r.fy || null, r.status, r.downloaded, r.upserted, r.retries, r.error],
    );
    if ((i + 1) % 25 === 0 || i === targets.length - 1) {
      await pool.query('UPDATE fill_jobs SET success=$2, with_data=$3, no_data=$4, invalid=$5, failed=$6, upserted=$7 WHERE id=$1',
        [jobId, c.success, c.with_data, c.no_data, c.invalid, c.failed, c.upserted]);
      jlog('progress', { done: i + 1, of: targets.length, ...c });
    }
  }

  // Rebuild rollups over the fill window (kind-aware: stock vs index/option).
  const isStock = targets.length > 0 && targets[0].extra.includes('--table-prefix');
  const rollupFn = isStock ? 'refresh_stock_rollups' : 'refresh_rollups';
  try {
    await pool.query(
      `SELECT ${rollupFn}(($1||' 00:00:00+05:30')::timestamptz, (($2::date + 1)||' 00:00:00+05:30')::timestamptz)`,
      [p.from, p.to],
    );
  } catch (e) { jlog('rollup refresh skipped', { err: e.message }); }

  const summary = `total=${targets.length} ok=${c.with_data} no_data=${c.no_data} invalid=${c.invalid} failed=${c.failed} upserted=${c.upserted} in ${((Date.now() - t0) / 1000).toFixed(1)}s`;
  await pool.query("UPDATE fill_jobs SET status='completed', finished_at=now(), summary=$2 WHERE id=$1", [jobId, summary]);
  jlog('fill complete', { summary });
  await pool.end();
}

main().catch(async (e) => {
  jlog('fatal', { err: e.message });
  try { await pool.query("UPDATE fill_jobs SET status='failed', finished_at=now(), error=$2 WHERE id=$1", [jobId, e.message]); } catch {}
  await pool.end().catch(() => {});
  process.exit(1);
});
