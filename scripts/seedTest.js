// End-to-end timeframe correctness test (no live market needed).
// Seeds known ticks for a throwaway symbol across 15 minutes, builds candles
// via the real projector, then compares the DB's 1m and 5m output (through
// get_candles, the same path the API uses) against an independent JS reference.
// Prints PASS/FAIL. Cleans up nothing by itself — remove with:
//   DELETE FROM instruments WHERE symbol='INDEX_SYNTH';  (cascade truncate ok)
//
// Run:  node scripts/seedTest.js
import { config } from '../src/config.js';
import { pool, query } from '../src/db.js';
import { describeInstrument, getInstrumentId } from '../src/instruments.js';
import { TickWriter } from '../src/writer.js';
import { Projector, sessionStart } from '../src/projector.js';
import { minuteBucket } from '../src/session.js';

const SYMBOL = 'INDEX_SYNTH';
const MINUTES = 15;

// --- build synthetic ticks: 4 ticks/min, deterministic O/H/L/C + rising volume
function makeTicks(start) {
  const ticks = [];
  let cum = 0;
  for (let m = 0; m < MINUTES; m++) {
    const base = 100 + m;
    const t0 = start.getTime() + m * 60_000;
    // order within minute: open, high, low, close
    const seq = [base, base + 2, base - 1, base + 1];
    seq.forEach((ltp, i) => {
      cum += 10;
      ticks.push({ ts: new Date(t0 + i * 10_000), ltp, cum });
    });
  }
  return ticks;
}

// --- independent reference (mirrors intended semantics) ---
function ref1m(ticks) {
  const map = new Map();
  let prev = null;
  for (const t of ticks) {
    const k = minuteBucket(t.ts).getTime();
    const vd = prev == null ? 0 : t.cum - prev;
    prev = t.cum;
    let c = map.get(k);
    if (!c) { c = { o: t.ltp, h: t.ltp, l: t.ltp, c: t.ltp, v: 0 }; map.set(k, c); }
    c.h = Math.max(c.h, t.ltp); c.l = Math.min(c.l, t.ltp); c.c = t.ltp; c.v += vd;
  }
  return [...map.entries()].sort((a, b) => a[0] - b[0]).map(([k, c]) => ({ t: k, ...c }));
}
function rollup(one, mins, originMs) {
  const map = new Map();
  for (const c of one) {
    const k = originMs + Math.floor((c.t - originMs) / (mins * 60_000)) * mins * 60_000;
    let g = map.get(k);
    if (!g) { g = { o: c.o, h: c.h, l: c.l, c: c.c, v: 0, first: c.t, last: c.t }; map.set(k, g); }
    if (c.t <= g.first) { g.o = c.o; g.first = c.t; }
    if (c.t >= g.last) { g.c = c.c; g.last = c.t; }
    g.h = Math.max(g.h, c.h); g.l = Math.min(g.l, c.l); g.v += c.v;
  }
  return [...map.entries()].sort((a, b) => a[0] - b[0]).map(([k, g]) => ({ t: k, ...g }));
}

function cmp(label, dbRows, refRows) {
  let ok = dbRows.length === refRows.length;
  const rowsOut = [];
  for (let i = 0; i < Math.max(dbRows.length, refRows.length); i++) {
    const d = dbRows[i], r = refRows[i];
    const match = d && r && d.o === r.o && d.h === r.h && d.l === r.l && d.c === r.c && Number(d.v) === r.v;
    if (!match) ok = false;
    rowsOut.push({ i, db: d && `O${d.o} H${d.h} L${d.l} C${d.c} V${d.v}`, ref: r && `O${r.o} H${r.h} L${r.l} C${r.c} V${r.v}`, match });
  }
  console.log(`\n[${label}] ${ok ? 'PASS' : 'FAIL'}  (db ${dbRows.length} rows / ref ${refRows.length} rows)`);
  for (const x of rowsOut) console.log(`  #${x.i} db:${x.db}  ref:${x.ref}  ${x.match ? 'ok' : '<< MISMATCH'}`);
  return ok;
}

async function main() {
  const now = new Date();
  const start = sessionStart(now, config.session.start, config.session.tz); // today 09:15 IST
  const end = new Date(start.getTime() + MINUTES * 60_000);

  const id = await getInstrumentId(describeInstrument({ index: 'SYNTH', symbol: SYMBOL, displayName: 'SYNTH' }));
  // clean any prior run for this symbol
  await query('DELETE FROM ticks WHERE instrument_id=$1', [id]);
  await query('DELETE FROM candles_1m WHERE instrument_id=$1', [id]);

  const ticks = makeTicks(start);
  const writer = new TickWriter();
  ticks.forEach((t) => writer.enqueue({ instrumentId: id, ts: t.ts, ltp: t.ltp, cumVolume: t.cum }));
  await writer.flush();

  const buckets = await new Projector().recomputeRange(start, end, now);
  console.log(`seeded ${ticks.length} ticks over ${MINUTES} min -> ${buckets} candles built`);

  // read through get_candles (the API's path)
  const q = async (tf) => (await query(
    `SELECT bucket_start, open o, high h, low l, close c, volume v
       FROM get_candles($1,$2::interval,$3,$4) ORDER BY bucket_start`,
    [SYMBOL, tf, start.toISOString(), end.toISOString()],
  )).rows;

  const db1 = (await q('1 minute')).map((r) => ({ t: +new Date(r.bucket_start), o: r.o, h: r.h, l: r.l, c: r.c, v: r.v }));
  const db5 = (await q('5 minutes')).map((r) => ({ t: +new Date(r.bucket_start), o: r.o, h: r.h, l: r.l, c: r.c, v: r.v }));

  const r1 = ref1m(ticks);
  const r5 = rollup(r1, 5, start.getTime());

  const p1 = cmp('1m', db1, r1);
  const p5 = cmp('5m', db5, r5);

  console.log(`\n==== ${p1 && p5 ? 'ALL PASS' : 'FAILURES PRESENT'} ====`);
  console.log(`Try the API too:\n  curl "http://localhost:${config.api.port}/candles?symbol=${SYMBOL}&tf=5m"`);
  console.log(`Cleanup:\n  DELETE FROM ticks WHERE instrument_id=${id}; DELETE FROM candles_1m WHERE instrument_id=${id}; DELETE FROM instruments WHERE instrument_id=${id};`);

  await pool.end();
  process.exit(p1 && p5 ? 0 : 1);
}

main().catch((e) => { console.error('seedTest fatal:', e.message); process.exit(1); });
