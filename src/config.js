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
  ws: {
    url: process.env.WS_URL || 'wss://api.vtrader.in',
    channels: (process.env.WS_CHANNELS || '')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean),
  },
  session: {
    start: process.env.SESSION_START || '09:15',
    end: process.env.SESSION_END || '15:30',
    tz: process.env.SESSION_TZ || 'Asia/Kolkata',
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
