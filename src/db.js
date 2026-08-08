import pg from 'pg';
import { config } from './config.js';
import { log } from './logger.js';

// pg returns BIGINT as string by default; keep counts as numbers where safe.
pg.types.setTypeParser(20, (v) => (v === null ? null : Number(v))); // int8
pg.types.setTypeParser(1700, (v) => (v === null ? null : Number(v))); // numeric
// DATE (1082): keep the raw 'YYYY-MM-DD' string. The default driver parses a
// bare date into a JS Date at the process's LOCAL midnight, which on an IST box
// shifts it back to the previous UTC day (2026-07-21 -> 2026-07-20T18:30Z) and
// corrupts any getUTCDate()-style formatting. A plain string is timezone-proof.
pg.types.setTypeParser(1082, (v) => v); // date -> 'YYYY-MM-DD'

export const pool = new pg.Pool({
  host: config.db.host,
  port: config.db.port,
  database: config.db.database,
  user: config.db.user,
  password: config.db.password,
  max: config.db.max,
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 10_000,
});

pool.on('error', (err) => log.error('pg pool error', { err: err.message }));

export const query = (text, params) => pool.query(text, params);

export async function withClient(fn) {
  const client = await pool.connect();
  try {
    return await fn(client);
  } finally {
    client.release();
  }
}

export async function tx(fn) {
  return withClient(async (client) => {
    try {
      await client.query('BEGIN');
      const r = await fn(client);
      await client.query('COMMIT');
      return r;
    } catch (e) {
      await client.query('ROLLBACK');
      throw e;
    }
  });
}
