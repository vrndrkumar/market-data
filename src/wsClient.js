import WebSocket from 'ws';
import { config } from './config.js';
import { log } from './logger.js';

// Resilient WS client: auto-reconnect with backoff, resubscribe on connect,
// heartbeat/watchdog to detect dead sockets. On reconnect the engine's dedup +
// replay logic transparently backfills any gap, so the client only needs to
// re-establish the stream.
export class MarketSocket {
  constructor({ onMessage }) {
    this.onMessage = onMessage;
    this.channels = config.ws.channels;
    this.backoff = 1000;
    this.maxBackoff = 30_000;
    this.ws = null;
    this.hbTimer = null;
    this.watchdog = null;
    this.lastMsgAt = 0;
    this.closed = false;
  }

  start() {
    this.closed = false;
    this._connect();
  }

  stop() {
    this.closed = true;
    this._clearTimers();
    if (this.ws) this.ws.terminate();
  }

  _connect() {
    log.info('ws connecting', { url: config.ws.url });
    const ws = new WebSocket(config.ws.url, { handshakeTimeout: 10_000 });
    this.ws = ws;

    ws.on('open', () => {
      this.backoff = 1000;
      this.lastMsgAt = Date.now();
      log.info('ws connected', { channels: this.channels.length });
      for (const ch of this.channels) {
        ws.send(JSON.stringify({ action: 'subscribe', channel: ch }));
      }
      this._startHeartbeat();
    });

    ws.on('message', (raw) => {
      this.lastMsgAt = Date.now();
      let msg;
      try {
        msg = JSON.parse(raw.toString());
      } catch {
        return; // ignore non-JSON frames
      }
      if (msg.type === 'subscribed') {
        log.debug('subscribed', { channel: msg.channel });
        return;
      }
      if (msg.type === 'data') {
        Promise.resolve(this.onMessage(msg)).catch((e) =>
          log.error('onMessage error', { err: e.message }),
        );
      }
    });

    ws.on('pong', () => (this.lastMsgAt = Date.now()));
    ws.on('close', (code) => {
      log.warn('ws closed', { code });
      this._scheduleReconnect();
    });
    ws.on('error', (err) => {
      log.warn('ws error', { err: err.message });
      // 'close' will follow and drive the reconnect.
    });
  }

  _startHeartbeat() {
    this._clearTimers();
    this.hbTimer = setInterval(() => {
      if (this.ws?.readyState === WebSocket.OPEN) this.ws.ping();
    }, 15_000);
    // Watchdog: if no frames (data or pong) for 45s, force a reconnect.
    this.watchdog = setInterval(() => {
      if (Date.now() - this.lastMsgAt > 45_000) {
        log.warn('ws stale, forcing reconnect');
        this.ws?.terminate();
      }
    }, 15_000);
  }

  _clearTimers() {
    clearInterval(this.hbTimer);
    clearInterval(this.watchdog);
    this.hbTimer = this.watchdog = null;
  }

  _scheduleReconnect() {
    this._clearTimers();
    if (this.closed) return;
    const wait = this.backoff;
    this.backoff = Math.min(this.backoff * 2, this.maxBackoff);
    log.info('ws reconnect scheduled', { ms: wait });
    setTimeout(() => this._connect(), wait);
  }
}
