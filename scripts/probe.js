// Standalone feed probe — no DB. Connects to the WS, subscribes to the
// configured channels, and prints the first messages per channel along with
// the parsed timestamp (IST) and whether the session filter would keep it.
// Run: node scripts/probe.js
import WebSocket from 'ws';
import { config } from '../src/config.js';
import { inSession } from '../src/session.js';

const seen = new Map(); // channel -> count
const MAX_PER_CHANNEL = 3;

const istFmt = new Intl.DateTimeFormat('en-GB', {
  timeZone: config.session.tz, dateStyle: 'short', timeStyle: 'medium',
});

console.log('connecting to', config.ws.url);
console.log('channels:', config.ws.channels.join(', '));

const ws = new WebSocket(config.ws.url, { handshakeTimeout: 10_000 });

ws.on('open', () => {
  console.log('CONNECTED. subscribing...');
  for (const ch of config.ws.channels) {
    ws.send(JSON.stringify({ action: 'subscribe', channel: ch }));
  }
});

ws.on('message', (raw) => {
  let m;
  try { m = JSON.parse(raw.toString()); } catch { return; }

  if (m.type === 'subscribed') { console.log('subscribed ->', m.channel); return; }
  if (m.type !== 'data' || !m.payload) return;

  const ch = m.channel;
  const n = seen.get(ch) || 0;
  if (n >= MAX_PER_CHANNEL) return;
  seen.set(ch, n + 1);

  const p = m.payload;
  const ts = new Date(Number(p.exchange_timestamp));
  console.log(
    `[${ch}] ltp=${p.ltp} vol=${p.volume ?? '-'} ` +
    `exch_ts=${p.exchange_timestamp} (IST ${istFmt.format(ts)}) ` +
    `inSession=${inSession(ts)} ${inSession(ts) ? 'KEEP' : 'DROP(out-of-session)'}`,
  );
});

ws.on('error', (e) => console.error('WS ERROR:', e.message));
ws.on('close', (c) => console.log('closed', c));

// Auto-exit after 15s so it doesn't run forever.
setTimeout(() => { console.log('\n--- probe done ---'); ws.close(); process.exit(0); }, 15_000);
