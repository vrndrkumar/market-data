import { query } from './db.js';
import { log } from './logger.js';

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
    const batch = this.buf;
    this.buf = [];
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
