// Map a timeframe token to a MATERIALIZED rollup table, or null if that
// timeframe isn't precomputed (then the API rolls it up on demand from 1m).
export function tfToTable(tf) {
  const s = String(tf || '').trim().toLowerCase();
  const M = {
    '1m': 'candles_1m', '1': 'candles_1m',
    '5m': 'candles_5m', '5': 'candles_5m',
    '15m': 'candles_15m', '15': 'candles_15m',
    '30m': 'candles_30m', '30': 'candles_30m',
    '1h': 'candles_60m', '60m': 'candles_60m', '60': 'candles_60m',
    '4h': 'candles_240m', '240m': 'candles_240m', '240': 'candles_240m',
    '1d': 'candles_1d', daily: 'candles_1d', day: 'candles_1d', d: 'candles_1d',
  };
  return M[s] || null;
}

// Map a timeframe token to a MATERIALIZED stock rollup table, or null if not
// available for stocks. Stocks use a 15-minute base, so only >= 15m exists.
export function tfToStockTable(tf) {
  const s = String(tf || '').trim().toLowerCase();
  const M = {
    '15m': 'stock_candles_15m', '15': 'stock_candles_15m',
    '30m': 'stock_candles_30m', '30': 'stock_candles_30m',
    '1h': 'stock_candles_60m', '60m': 'stock_candles_60m', '60': 'stock_candles_60m',
    '4h': 'stock_candles_240m', '240m': 'stock_candles_240m', '240': 'stock_candles_240m',
    '1d': 'stock_candles_1d', daily: 'stock_candles_1d', day: 'stock_candles_1d', d: 'stock_candles_1d',
  };
  return M[s] || null;
}

// Map a timeframe token to a Postgres INTERVAL string.
// Supports arbitrary values: 1m,2m,3m,5m,15m,30m,45m,1h,4h,1d,daily, etc.
export function tfToInterval(tf) {
  if (!tf) return null;
  const s = String(tf).trim().toLowerCase();
  if (s === 'daily' || s === 'day' || s === '1d') return '1 day';

  const m = /^(\d+)\s*(s|sec|m|min|h|hr|hour|d|day)s?$/.exec(s);
  if (!m) return null;
  const n = Number(m[1]);
  if (n <= 0) return null;
  const unit = m[2];
  if (unit === 's' || unit === 'sec') return `${n} seconds`;
  if (unit === 'm' || unit === 'min') return `${n} minutes`;
  if (unit === 'h' || unit === 'hr' || unit === 'hour') return `${n} hours`;
  return `${n} days`;
}
