// One-shot end-to-end ingest test (no session filter, no long-running engine).
// Connects for ~20s, ACCEPTS every valid tick regardless of session, writes it
// through the real registry + tick writer, then prints DB counts. Proves the
// full path: WS -> parse -> instrument register -> tick insert.
// Run: node scripts/testIngest.js
import WebSocket from 'ws';
import { config } from '../src/config.js';
import { pool, query } from '../src/db.js';
import { describeInstrument, getInstrumentId } from '../src/instruments.js';
import { TickWriter } from '../src/writer.js';

const writer = new TickWriter();
let received = 0;
let accepted = 0;

const ws = new WebSocket(config.ws.url, { handshakeTimeout: 10_000 });

ws.on('open', () => {
  console.log('CONNECTED; subscribing to', config.ws.channels.length, 'channels');
  for (const ch of config.ws.channels) {
    ws.send(JSON.stringify({ action: 'subscribe', channel: ch }));
  }
});

ws.on('message', async (raw) => {
  let m;
  try { m = JSON.parse(raw.toString()); } catch { return; }
  if (m.type !== 'data' || !m.payload) return;
  received++;

  const p = m.payload;
  const ltp = Number(p.ltp);
  const tsMs = Number(p.exchange_timestamp);
  if (!Number.isFinite(ltp) || ltp <= 0 || !Number.isFinite(tsMs)) return;

  const desc = describeInstrument(p);
  const instrumentId = await getInstrumentId(desc);
  writer.enqueue({
    instrumentId,
    ts: new Date(tsMs),
    ltp,
    cumVolume: p.volume != null ? Number(p.volume) : null,
  });
  accepted++;
  console.log(`ACCEPT ${desc.symbol}  ltp=${ltp}  vol=${p.volume ?? '-'}`);
});

ws.on('error', (e) => console.error('WS ERROR:', e.message));

const flushTimer = setInterval(() => writer.flush().catch((e) => console.error('flush', e.message)), 1000);

setTimeout(async () => {
  clearInterval(flushTimer);
  ws.close();
  await writer.flush();

  const inst = await query('SELECT count(*)::int c FROM instruments');
  const tk = await query('SELECT count(*)::int c FROM ticks');
  const last = await query(
    `SELECT i.symbol, t.ts, t.ltp, t.cum_volume
       FROM ticks t JOIN instruments i USING (instrument_id)
      ORDER BY t.ts DESC LIMIT 5`,
  );

  console.log('\n--- RESULT ---');
  console.log('messages received :', received);
  console.log('ticks accepted    :', accepted);
  console.log('instruments in DB :', inst.rows[0].c);
  console.log('ticks in DB       :', tk.rows[0].c);
  console.log('latest ticks      :', JSON.stringify(last.rows, null, 2));

  await pool.end();
  process.exit(0);
}, 20_000);
