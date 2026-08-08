#!/usr/bin/env node
/*
 * Stock EOD job (run after close each trading day).
 *   1. backfill_stocks.js --to <today>  -> grabs the just-closed day's 15m bars
 *      for every active equity (gap-aware resume, so only the new day is fetched
 *      once history exists).
 *   2. rollup_stocks.js --from <today-3d> --to <tomorrow> -> refreshes the stock
 *      30m/1h/4h/1d rollups over a small recent window (cheap, idempotent).
 *
 * Wired to a systemd timer (market-data-stocks-eod.timer). Run the one-time full
 * history backfill manually first; after that this keeps stocks current.
 */
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const __dir = dirname(fileURLToPath(import.meta.url));
const log = (msg, extra) => console.log(JSON.stringify({ t: new Date().toISOString(), msg, ...(extra || {}) }));

const istYmd = (d) => new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit' }).format(d);
const today = istYmd(new Date());
const from3 = istYmd(new Date(Date.now() - 3 * 86400000));
const tomorrow = istYmd(new Date(Date.now() + 86400000));

function run(script, args) {
  log('eod-stocks step', { script, args });
  const r = spawnSync(process.execPath, [join(__dir, script), ...args], { stdio: 'inherit' });
  return r.status ?? 1;
}

log('stock EOD start', { today });

// 1) pull today's 15m for all active equities
const bfStatus = run('backfill_stocks.js', ['--to', today]);
if (bfStatus !== 0) log('backfill-stocks returned non-zero (continuing to rollup)', { status: bfStatus });

// 2) refresh stock rollups over the recent window (include today's buckets)
const rlStatus = run('rollup_stocks.js', ['--from', from3, '--to', tomorrow]);

log('stock EOD complete', { backfill_status: bfStatus, rollup_status: rlStatus });
process.exit(bfStatus === 0 && rlStatus === 0 ? 0 : 1);
