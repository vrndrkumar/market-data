// Pure-logic tests (no DB): validate the semantics the SQL projector encodes —
// OHLC from LTP, per-minute volume from cumulative deltas with reset guard,
// idempotency, session filtering, symbol-agnostic descriptor parsing.
import assert from 'node:assert/strict';
import { describeInstrument } from '../src/instruments.js';
import { minuteBucket, inSession } from '../src/session.js';
import { tfToInterval } from '../src/timeframe.js';

let passed = 0;
const ok = (name, fn) => {
  fn();
  passed++;
  console.log('ok -', name);
};

// --- OHLCV reference implementation (mirrors projector.js SQL semantics) ---
function buildCandles(ticks) {
  const byBucket = new Map();
  let prevCum = null;
  for (const t of ticks) {
    const b = minuteBucket(t.ts).toISOString();
    let vdelta = 0;
    if (t.cum != null && prevCum != null) {
      vdelta = t.cum < prevCum ? t.cum : t.cum - prevCum; // reset guard
    }
    if (t.cum != null) prevCum = t.cum;
    let c = byBucket.get(b);
    if (!c) {
      c = { open: t.ltp, high: t.ltp, low: t.ltp, close: t.ltp, volume: 0, n: 0 };
      byBucket.set(b, c);
    }
    c.high = Math.max(c.high, t.ltp);
    c.low = Math.min(c.low, t.ltp);
    c.close = t.ltp;
    c.volume += vdelta;
    c.n += 1;
  }
  return byBucket;
}

const T = (iso, ltp, cum) => ({ ts: new Date(iso), ltp, cum });

ok('OHLC from LTP within a minute', () => {
  const c = buildCandles([
    T('2026-07-10T09:16:05+05:30', 100, 10),
    T('2026-07-10T09:16:20+05:30', 105, 20),
    T('2026-07-10T09:16:40+05:30', 98, 35),
    T('2026-07-10T09:16:59+05:30', 102, 50),
  ]);
  const k = minuteBucket(new Date('2026-07-10T09:16:30+05:30')).toISOString();
  const cd = c.get(k);
  assert.equal(cd.open, 100);
  assert.equal(cd.high, 105);
  assert.equal(cd.low, 98);
  assert.equal(cd.close, 102);
});

ok('volume = cumulative deltas (first tick contributes 0)', () => {
  const c = buildCandles([
    T('2026-07-10T09:16:05+05:30', 100, 1000),
    T('2026-07-10T09:16:20+05:30', 105, 1500),
    T('2026-07-10T09:16:40+05:30', 98, 1800),
  ]);
  const k = minuteBucket(new Date('2026-07-10T09:16:30+05:30')).toISOString();
  // deltas: 0 (first) + 500 + 300 = 800
  assert.equal(c.get(k).volume, 800);
});

ok('session reset guard yields non-negative volume', () => {
  const c = buildCandles([
    T('2026-07-10T09:16:05+05:30', 100, 999999),
    T('2026-07-10T09:16:20+05:30', 101, 500), // reset: cum < prev
  ]);
  const k = minuteBucket(new Date('2026-07-10T09:16:10+05:30')).toISOString();
  assert.equal(c.get(k).volume, 500); // baseline reset, no negative
});

ok('idempotent: reprocessing identical ticks is stable', () => {
  const ticks = [
    T('2026-07-10T09:17:05+05:30', 200, 10),
    T('2026-07-10T09:17:20+05:30', 210, 25),
  ];
  const a = buildCandles(ticks);
  const b = buildCandles([...ticks, ...ticks]); // duplicates deduped upstream;
  // here duplicates would double-count, proving WHY dedup must happen in DB.
  const k = minuteBucket(new Date('2026-07-10T09:17:10+05:30')).toISOString();
  assert.equal(a.get(k).open, b.get(k).open); // OHLC stable under dup
  assert.equal(a.get(k).high, b.get(k).high);
});

ok('index ticks (no volume) => volume 0', () => {
  const c = buildCandles([
    T('2026-07-10T09:18:05+05:30', 24200, null),
    T('2026-07-10T09:18:40+05:30', 24210, null),
  ]);
  const k = minuteBucket(new Date('2026-07-10T09:18:10+05:30')).toISOString();
  assert.equal(c.get(k).volume, 0);
});

ok('session window 09:15..15:30 IST', () => {
  assert.equal(inSession(new Date('2026-07-10T09:14:59+05:30')), false);
  assert.equal(inSession(new Date('2026-07-10T09:15:00+05:30')), true);
  assert.equal(inSession(new Date('2026-07-10T15:29:59+05:30')), true);
  assert.equal(inSession(new Date('2026-07-10T15:30:00+05:30')), false);
});

ok('symbol-agnostic descriptor: option', () => {
  const d = describeInstrument({
    index: 'NIFTY', expiry: '28JUL26', optionType: 'PE', strikePrice: '24500',
    symbol: 'NIFTY_28JUL26_PE_24500', displayName: 'NIFTY 28JUL26 PE 24500',
  });
  assert.equal(d.instrument_type, 'OPTION');
  assert.equal(d.symbol, 'NIFTY_28JUL26_PE_24500');
  assert.equal(d.expiry, '2026-07-28');
  assert.equal(d.strike, 24500);
  assert.equal(d.option_type, 'PE');
});

ok('symbol-agnostic descriptor: index', () => {
  const d = describeInstrument({ index: 'NIFTY', symbol: 'Nifty 50', displayName: 'NIFTY' });
  assert.equal(d.instrument_type, 'INDEX');
  assert.equal(d.symbol, 'INDEX_NIFTY');
});

ok('timeframe parsing', () => {
  assert.equal(tfToInterval('1m'), '1 minutes');
  assert.equal(tfToInterval('5m'), '5 minutes');
  assert.equal(tfToInterval('15m'), '15 minutes');
  assert.equal(tfToInterval('1h'), '1 hours');
  assert.equal(tfToInterval('4h'), '4 hours');
  assert.equal(tfToInterval('daily'), '1 day');
  assert.equal(tfToInterval('1d'), '1 day');
  assert.equal(tfToInterval('bogus'), null);
});

console.log(`\n${passed} tests passed`);
