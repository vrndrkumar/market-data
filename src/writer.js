import { query } from './db.js';
import { log } from './logger.js';

// A tick timestamp outside this window is corrupt (e.g. a microsecond value that
// parses to year 58577). Such a row makes Postgres reject the whole batch insert
// ("time zone displacement out of range"), so we drop it before writing.
const TS_MIN_MS = Date.UTC(2000, 0, 1);
const TS_FUTURE_SLACK_MS = 2 * 24 * 60 * 60 * 1000;
const saneTs = (d) => {
  const ms = d instanceof Date ? d.getTime() : Number(d);
  return Number.isFinite(ms) && ms >= TS_MIN_MS && ms <= Date.now() + TS_FUTURE_SLACK_MS;
};

// Batches normalized ticks and flushes them to the durable tick log.
// Inserts are idempotent: the uq_ticks_dedup unique index + ON CONFLICT DO
// NOTHING collapse snapshot repeats and any post-crash replay to a single row.
export class TickWriter {
  constructor() {
    this.buf = [];
    this.flushing = false;
    this.written = 0;
  }

  enqueue(tick) {
    this.buf.push(tick);
  }

  size() {
    return this.buf.length;
  }

  async flush() {
    if (this.flushing || this.buf.length === 0) return 0;
    this.flushing = true;
    let batch = this.buf;
    this.buf = [];

    // Drop rows with an out-of-range timestamp: a single one would fail the
    // whole batch insert and (via re-queue) permanently block all writes.
    const clean = batch.filter((t) => saneTs(t.ts));
    if (clean.length !== batch.length) {
      log.warn('dropped ticks with bad timestamp', { dropped: batch.length - clean.length });
      batch = clean;
    }
    if (batch.length === 0) {
      this.flushing = false;
      return 0;
    }

    try {
      const ids = new Array(batch.length);
      const tss = new Array(batch.length);
      const ltps = new Array(batch.length);
      const vols = new Array(batch.length);
      for (let i = 0; i < batch.length; i++) {
        ids[i] = batch[i].instrumentId;
        tss[i] = batch[i].ts.toISOString();
        ltps[i] = batch[i].ltp;
        vols[i] = batch[i].cumVolume; // may be null
      }
      await query(
        `INSERT INTO ticks (instrument_id, ts, ltp, cum_volume)
         SELECT * FROM unnest(
           $1::bigint[], $2::timestamptz[], $3::float8[], $4::bigint[]
         )
         ON CONFLICT DO NOTHING`,
        [ids, tss, ltps, vols],
      );
      this.written += batch.length;
      return batch.length;
    } catch (e) {
      // Re-queue on failure so nothing is lost; next tick still durable.
      this.buf = batch.concat(this.buf);
      log.error('tick flush failed, re-queued', { err: e.message, queued: this.buf.length });
      return 0;
    } finally {
      this.flushing = false;
    }
  }
}
