import 'dotenv/config';

const bool = (v, d = false) =>
  v === undefined ? d : ['1', 'true', 'yes', 'on'].includes(String(v).toLowerCase());

export const config = {
  db: {
    host: process.env.PGHOST || '127.0.0.1',
    port: Number(process.env.PGPORT || 5432),
    database: process.env.PGDATABASE || 'vtrader',
    user: process.env.PGUSER || 'vtrader',
    password: process.env.PGPASSWORD || '',
    max: Number(process.env.PG_POOL_MAX || 10),
  },
  // Live feed source: 'redis' (subscribe directly to the Redis the publisher
  // writes to — fewer hops, lower latency) or 'ws' (via the api.vtrader.in gateway).
  feed: (process.env.FEED_SOURCE || 'redis').toLowerCase(),
  redis: {
    host: process.env.REDIS_HOST || '127.0.0.1',
    port: Number(process.env.REDIS_PORT || 6379),
    patterns: (process.env.REDIS_PATTERNS || 'INDEX_TICK_*,OPTION_CHAIN_*')
      .split(',').map((s) => s.trim()).filter(Boolean),
  },
  ws: {
    url: process.env.WS_URL || 'wss://api.vtrader.in',
    channels: (process.env.WS_CHANNELS || '')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean),
  },
  session: {
    start: process.env.SESSION_START || '09:15',
    // Close moved to 15:40 IST after SEBI's Closing Auction Session (CAS) on
    // NSE/BSE. Continuous trading data is kept through the 15:39->15:40 bar.
    // (Set 15:41 to also capture a closing-auction print stamped exactly 15:40.)
    end: process.env.SESSION_END || '15:40',
    tz: process.env.SESSION_TZ || 'Asia/Kolkata',
    // Trade only on weekdays (Mon-Fri). NSE/BSE run mock/test sessions on some
    // Saturdays/Sundays that publish junk ticks; dropping weekends keeps that
    // out of the store. Set false only for controlled testing.
    tradingDaysOnly: bool(process.env.SESSION_TRADING_DAYS_ONLY, true),
  },
  engine: {
    tickFlushMs: Number(process.env.TICK_FLUSH_MS || 1000),
    formingFlushMs: Number(process.env.FORMING_FLUSH_MS || 2000),
    dropOutsideSession: bool(process.env.DROP_TICKS_OUTSIDE_SESSION, true),
  },
  api: {
    port: Number(process.env.API_PORT || 8080),
    host: process.env.API_HOST || '0.0.0.0',
  },
};
