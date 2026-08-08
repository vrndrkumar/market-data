// Technical indicators computed on an ascending array of candles.
// Each candle: { t: epochSeconds, o, h, l, c, v }  (numbers).
//
// Design notes
// - Pure functions; no I/O. The API layer fetches candles and calls compute().
// - SMA / EMA / Bollinger match the legacy API's response shape exactly.
// - Bollinger uses POPULATION standard deviation (same as TradingView `ta.stdev`).
// - EMA / RSI / ATR / Supertrend use Wilder-style seeding for stability.
// - VWAP is session-anchored to the latest candle's IST trading day.

const IST = 'Asia/Kolkata';
const istDate = (epochSec) =>
  new Intl.DateTimeFormat('en-CA', { timeZone: IST, year: 'numeric', month: '2-digit', day: '2-digit' })
    .format(new Date(epochSec * 1000));

// ---- primitives -----------------------------------------------------------

export function sma(values, length) {
  if (!Array.isArray(values) || values.length < length) return null;
  let s = 0;
  for (let i = values.length - length; i < values.length; i++) s += values[i];
  return s / length;
}

// Full EMA series (index-aligned with `values`; undefined before it's defined).
export function emaSeries(values, length) {
  const out = new Array(values.length).fill(undefined);
  if (values.length < length) return out;
  let prev = 0;
  for (let i = 0; i < length; i++) prev += values[i];
  prev /= length; // seed = SMA of first `length`
  out[length - 1] = prev;
  const k = 2 / (length + 1);
  for (let i = length; i < values.length; i++) {
    prev = values[i] * k + prev * (1 - k);
    out[i] = prev;
  }
  return out;
}

export function ema(values, length) {
  const s = emaSeries(values, length);
  const last = s[s.length - 1];
  return last == null ? null : last;
}

export function bollinger(values, length, mult = 2) {
  if (values.length < length) return null;
  const slice = values.slice(-length);
  const mean = slice.reduce((a, b) => a + b, 0) / length;
  const variance = slice.reduce((a, b) => a + (b - mean) ** 2, 0) / length; // population
  const sd = Math.sqrt(variance);
  return { middle: mean, upperBand: mean + mult * sd, lowerBand: mean - mult * sd };
}

export function rsi(values, length = 14) {
  if (values.length < length + 1) return null;
  let gain = 0, loss = 0;
  for (let i = 1; i <= length; i++) {
    const ch = values[i] - values[i - 1];
    if (ch >= 0) gain += ch; else loss -= ch;
  }
  gain /= length; loss /= length;
  for (let i = length + 1; i < values.length; i++) {
    const ch = values[i] - values[i - 1];
    gain = (gain * (length - 1) + (ch > 0 ? ch : 0)) / length;
    loss = (loss * (length - 1) + (ch < 0 ? -ch : 0)) / length;
  }
  if (loss === 0) return 100;
  if (gain === 0) return 0;
  return 100 - 100 / (1 + gain / loss);
}

// Wilder ATR series (RMA of True Range); index-aligned, undefined before defined.
export function atrSeries(highs, lows, closes, length = 14) {
  const n = closes.length;
  const out = new Array(n).fill(undefined);
  if (n < length + 1) return out;
  const tr = new Array(n);
  tr[0] = highs[0] - lows[0];
  for (let i = 1; i < n; i++) {
    tr[i] = Math.max(
      highs[i] - lows[i],
      Math.abs(highs[i] - closes[i - 1]),
      Math.abs(lows[i] - closes[i - 1]),
    );
  }
  // seed = SMA of TR[1..length], first ATR at index `length`
  let prev = 0;
  for (let i = 1; i <= length; i++) prev += tr[i];
  prev /= length;
  out[length] = prev;
  for (let i = length + 1; i < n; i++) {
    prev = (prev * (length - 1) + tr[i]) / length;
    out[i] = prev;
  }
  return out;
}

export function atr(highs, lows, closes, length = 14) {
  const s = atrSeries(highs, lows, closes, length);
  const last = s[s.length - 1];
  return last == null ? null : last;
}

// Supertrend. Returns { value, direction } where direction is 'up' (bullish,
// line below price) or 'down' (bearish, line above price).
export function supertrend(highs, lows, closes, period = 10, mult = 3) {
  const n = closes.length;
  const at = atrSeries(highs, lows, closes, period);
  let start = at.findIndex((x) => x != null);
  if (start < 0) return null;

  let finalUpper = 0, finalLower = 0, st = 0, dir = 1; // 1 = up/bullish, -1 = down
  let prevUpper = 0, prevLower = 0, prevSt = 0;
  for (let i = start; i < n; i++) {
    const hl2 = (highs[i] + lows[i]) / 2;
    const basicUpper = hl2 + mult * at[i];
    const basicLower = hl2 - mult * at[i];
    if (i === start) {
      finalUpper = basicUpper; finalLower = basicLower;
      st = closes[i] <= finalUpper ? finalUpper : finalLower;
      dir = closes[i] <= finalUpper ? -1 : 1;
    } else {
      finalUpper = (basicUpper < prevUpper || closes[i - 1] > prevUpper) ? basicUpper : prevUpper;
      finalLower = (basicLower > prevLower || closes[i - 1] < prevLower) ? basicLower : prevLower;
      if (prevSt === prevUpper) {
        st = closes[i] <= finalUpper ? finalUpper : finalLower;
      } else {
        st = closes[i] >= finalLower ? finalLower : finalUpper;
      }
      dir = st === finalLower ? 1 : -1;
    }
    prevUpper = finalUpper; prevLower = finalLower; prevSt = st;
  }
  return { value: st, direction: dir === 1 ? 'up' : 'down' };
}

export function macd(values, fast = 12, slow = 26, signalLen = 9) {
  if (values.length < slow + signalLen) return null;
  const ef = emaSeries(values, fast);
  const es = emaSeries(values, slow);
  const macdLine = [];
  const idx = [];
  for (let i = 0; i < values.length; i++) {
    if (ef[i] != null && es[i] != null) { macdLine.push(ef[i] - es[i]); idx.push(i); }
  }
  if (macdLine.length < signalLen) return null;
  const sig = emaSeries(macdLine, signalLen);
  const m = macdLine[macdLine.length - 1];
  const s = sig[sig.length - 1];
  return { macd: m, signal: s, histogram: m - s };
}

// Session VWAP anchored to the latest candle's IST trading day.
export function vwap(candles) {
  if (!candles.length) return null;
  const day = istDate(candles[candles.length - 1].t);
  let pv = 0, vol = 0;
  for (const k of candles) {
    if (istDate(k.t) !== day) continue;
    const typical = (k.h + k.l + k.c) / 3;
    const v = k.v || 0;
    pv += typical * v; vol += v;
  }
  if (vol <= 0) return null; // no volume in session (e.g. legacy index candles)
  return pv / vol;
}

// ---- dispatcher -----------------------------------------------------------

// Canonical name + display label (matches legacy where it exists), and the
// warmup (how many trailing candles the API should fetch) as a fn of length.
export const INDICATORS = {
  sma:        { label: 'SMA',           defLen: 20, warmup: (L) => L + 5 },
  ema:        { label: 'EMA',           defLen: 20, warmup: (L) => L * 6 + 50 },
  bollinger:  { label: 'BOLINGER_BAND', defLen: 20, warmup: (L) => L + 5 },
  vwap:       { label: 'VWAP',          defLen: 0,  warmup: () => 600 },
  supertrend: { label: 'SUPERTREND',    defLen: 10, warmup: (L) => L * 6 + 60 },
  rsi:        { label: 'RSI',           defLen: 14, warmup: (L) => L * 8 + 60 },
  atr:        { label: 'ATR',           defLen: 14, warmup: (L) => L * 8 + 60 },
  macd:       { label: 'MACD',          defLen: 0,  warmup: () => 26 * 10 + 60 },
};

// Accept legacy / alternate spellings.
const ALIAS = {
  sma: 'sma', ema: 'ema', vwap: 'vwap',
  bollinger: 'bollinger', bollinger_band: 'bollinger', bollingerband: 'bollinger',
  bolinger: 'bollinger', bolinger_band: 'bollinger', bb: 'bollinger',
  supertrend: 'supertrend', super_trend: 'supertrend', st: 'supertrend',
  rsi: 'rsi', atr: 'atr', macd: 'macd',
};

export function canonicalName(name) {
  return ALIAS[String(name || '').trim().toLowerCase().replace(/[\s-]+/g, '_')] || null;
}

// Compute an indicator over ascending candle rows. Returns { value, length, extra }
// or null if there isn't enough data.
export function compute(name, candles, opts = {}) {
  const key = canonicalName(name);
  if (!key) return { error: `unknown indicator: ${name}` };
  const spec = INDICATORS[key];
  const length = Number.isFinite(opts.length) && opts.length > 0 ? Math.floor(opts.length) : spec.defLen;
  const closes = candles.map((k) => k.c);
  const highs = candles.map((k) => k.h);
  const lows = candles.map((k) => k.l);

  let value = null; const extra = {};
  switch (key) {
    case 'sma': value = sma(closes, length); break;
    case 'ema': value = ema(closes, length); break;
    case 'bollinger': {
      const mult = Number.isFinite(opts.stddev) ? opts.stddev : 2;
      value = bollinger(closes, length, mult);
      extra.stddev = mult;
      break;
    }
    case 'vwap': value = vwap(candles); break;
    case 'rsi': value = rsi(closes, length); break;
    case 'atr': value = atr(highs, lows, closes, length); break;
    case 'supertrend': {
      const mult = Number.isFinite(opts.multiplier) ? opts.multiplier : 3;
      value = supertrend(highs, lows, closes, length, mult);
      extra.multiplier = mult;
      break;
    }
    case 'macd': {
      const fast = Number.isFinite(opts.fast) ? Math.floor(opts.fast) : 12;
      const slow = Number.isFinite(opts.slow) ? Math.floor(opts.slow) : 26;
      const signal = Number.isFinite(opts.signal) ? Math.floor(opts.signal) : 9;
      value = macd(closes, fast, slow, signal);
      Object.assign(extra, { fast, slow, signal });
      break;
    }
    default: return { error: `unhandled indicator: ${key}` };
  }
  return { label: spec.label, length, value, extra, warmup: spec.warmup(length) };
}
