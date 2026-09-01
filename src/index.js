import { config } from './config.js';
import { log } from './logger.js';
import { pool } from './db.js';
import { MarketSocket } from './wsClient.js';
import { RedisFeed } from './redisFeed.js';
import { normalize } from './normalizer.js';
import { TickWriter } from './writer.js';
import { Projector, sessionStart } from './projector.js';
import { refreshIndexMaster, startIndexMasterRefresh } from './index_master.js';

const RECENT_WINDOW_MS = 3 * 60_000; // recompute the trailing 3 minutes each cycle
const GRACE_MS = 3_000; // late-tick grace before a candle is marked final

const writer = new TickWriter();
const projector = new Projector();
let recomputing = false;

async function recomputeRecent() {
  if (recomputing) return;
  recomputing = true;
  try {
    const now = new Date();
    await projector.recomputeRange(
      new Date(now.getTime() - RECENT_WINDOW_MS),
      now,
      new Date(now.getTime() - GRACE_MS),
    );
  } catch (e) {
    log.error('recompute recent failed', { err: e.message });
  } finally {
    recomputing = false;
  }
}

// Refresh the materialized higher-timeframe tables (candles_5m/15m/30m/60m/240m/1d)
// for the current session from candles_1m. Runs on a slow cadence — higher TFs
// don't need sub-second freshness — so the API can serve them from small
// precomputed tables instead of aggregating 1m rows on every request.
let rollingUp = false;
async function refreshRollups() {
  if (rollingUp) return;
  rollingUp = true;
  try {
    const now = new Date();
    const start = sessionStart(now, config.session.start, config.session.tz);
    if (now >= start) {
      await pool.query('SELECT refresh_rollups($1, $2)', [start.toISOString(), now.toISOString()]);
    }
  } catch (e) {
    log.error('rollup refresh failed', { err: e.message });
  } finally {
    rollingUp = false;
  }
}

// Crash/restart recovery: rebuild the entire current session's candles from the
// durable tick log. Idempotent, so running it every boot is always safe.
async function recoverSession() {
  const now = new Date();
  const start = sessionStart(now, config.session.start, config.session.tz);
  if (now < start) {
    log.info('pre-session boot; nothing to recover');
    return;
  }
  try {
    const n = await projector.recomputeRange(start, now, new Date(now.getTime() - GRACE_MS));
    log.info('session recovery complete', { buckets: n, since: start.toISOString() });
  } catch (e) {
    log.error('session recovery failed', { err: e.message });
  }
}

async function main() {
  log.info('candle engine starting', {
    db: `${config.db.host}:${config.db.port}/${config.db.database}`,
    channels: config.ws.channels.length,
  });

  // 1) Verify DB connectivity up front.
  await pool.query('SELECT 1');

  // 1b) Load the index master (which underlyings are 24x7 crypto) so the
  //     normalizer can exempt them from the NSE session gate.
  await refreshIndexMaster().catch((e) => log.error('index-master init failed', { err: e.message }));
  startIndexMasterRefresh();

  // 2) Recover current session from ticks before accepting live traffic.
  await recoverSession();

  // 3) Start ingesting. Feed source is selectable: 'redis' (direct, default) or
  //    'ws' (via the api.vtrader.in gateway). Same onMessage contract.
  const onMessage = async (msg) => {
    const tick = await normalize(msg);
    if (tick) writer.enqueue(tick);
  };
  const feed = config.feed === 'ws' ? new MarketSocket({ onMessage }) : new RedisFeed({ onMessage });
  log.info('feed source', { source: config.feed === 'ws' ? 'ws:' + config.ws.url : 'redis:' + config.redis.host + ':' + config.redis.port });
  feed.start();

  // 4) Periodic tick flush + candle recompute.
  const flushTimer = setInterval(() => writer.flush().catch(() => {}), config.engine.tickFlushMs);
  const recomputeTimer = setInterval(recomputeRecent, config.engine.formingFlushMs);
  // Higher-timeframe rollup refresh (default every 60s).
  const rollupMs = Number(process.env.ROLLUP_REFRESH_MS || 60_000);
  const rollupTimer = setInterval(refreshRollups, rollupMs);

  // 5) Heartbeat log.
  const statTimer = setInterval(
    () => log.info('engine stat', { buffered: writer.size(), written: writer.written }),
    30_000,
  );

  // 6) Graceful shutdown: flush, one final recompute, close.
  let shuttingDown = false;
  const shutdown = async (sig) => {
    if (shuttingDown) return;
    shuttingDown = true;
    log.info('shutting down', { sig });
    clearInterval(flushTimer);
    clearInterval(recomputeTimer);
    clearInterval(rollupTimer);
    clearInterval(statTimer);
    feed.stop();
    try {
      await writer.flush();
      await recomputeRecent();
    } catch (e) {
      log.error('shutdown flush error', { err: e.message });
    }
    await pool.end().catch(() => {});
    process.exit(0);
  };
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('uncaughtException', (e) => log.error('uncaughtException', { err: e.message }));
  process.on('unhandledRejection', (e) =>
    log.error('unhandledRejection', { err: e?.message || String(e) }),
  );
}

main().catch((e) => {
  log.error('fatal', { err: e.message });
  process.exit(1);
});
