// Applies the schema to TimescaleDB. Creates the target database if missing
// (requires the connecting role to have CREATEDB), then runs sql/*.sql in order.
import { readFile, readdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import pg from 'pg';
import { config } from './config.js';

const __dir = dirname(fileURLToPath(import.meta.url));
const sqlDir = join(__dir, '..', 'sql');

async function ensureDatabase() {
  const admin = new pg.Client({
    host: config.db.host,
    port: config.db.port,
    user: config.db.user,
    password: config.db.password,
    database: process.env.PG_ADMIN_DB || 'postgres',
  });
  await admin.connect();
  const { rows } = await admin.query('SELECT 1 FROM pg_database WHERE datname = $1', [
    config.db.database,
  ]);
  if (rows.length === 0) {
    console.log(`creating database ${config.db.database} ...`);
    await admin.query(`CREATE DATABASE "${config.db.database.replace(/"/g, '""')}"`);
  } else {
    console.log(`database ${config.db.database} already exists`);
  }
  await admin.end();
}

async function run() {
  try {
    await ensureDatabase();
  } catch (e) {
    console.warn(
      `could not auto-create database (${e.message}). ` +
        `Create it manually as '${config.db.database}', then re-run migrate.`,
    );
  }

  const client = new pg.Client({
    host: config.db.host,
    port: config.db.port,
    user: config.db.user,
    password: config.db.password,
    database: config.db.database,
  });
  await client.connect();
  // Apply every sql/NNN_*.sql in numeric order (auto-picks up new migrations).
  const files = (await readdir(sqlDir))
    .filter((f) => /^\d+.*\.sql$/.test(f))
    .sort();
  for (const f of files) {
    const sql = await readFile(join(sqlDir, f), 'utf8');
    console.log(`applying ${f} ...`);
    await client.query(sql);
  }
  await client.end();
  console.log('migration complete.');
}

run().catch((e) => {
  console.error('migration failed:', e.message);
  process.exit(1);
});
