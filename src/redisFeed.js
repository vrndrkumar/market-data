import Redis from 'ioredis';
import { config } from './config.js';
import { log } from './logger.js';

// Direct Redis feed: subscribe to the same channels the publisher writes to
// (INDEX_TICK_*, OPTION_CHAIN_*), skipping the api.vtrader.in WS gateway. One
// fewer hop/process => lower latency and fewer places to fall behind or drop.
//
// Same interface as MarketSocket (start/stop + onMessage). The publisher writes
// the raw tick payload to each channel; we wrap it as {type,channel,pattern,
// payload} so the existing normalizer works unchanged.
export class RedisFeed {
  constructor({ onMessage, patterns }) {
    this.onMessage = onMessage;
    this.patterns = patterns || config.redis.patterns;
    this.sub = null;
    this.count = 0;
  }

  start() {
    this.sub = new Redis({
      host: config.redis.host,
      port: config.redis.port,
      lazyConnect: false,
      maxRetriesPerRequest: null,       // keep trying (pub/sub connection)
      retryStrategy: (times) => Math.min(times * 200, 5000), // backoff to 5s
    });

    this.sub.on('connect', () => log.info('redis feed connected', { host: config.redis.host, port: config.redis.port }));
    this.sub.on('error', (e) => log.warn('redis feed error', { err: e.message }));
    this.sub.on('reconnecting', () => log.info('redis feed reconnecting'));
    this.sub.on('end', () => log.warn('redis feed connection ended'));

    this.sub.psubscribe(...this.patterns, (err, count) => {
      if (err) log.error('redis psubscribe failed', { err: err.message, patterns: this.patterns });
      else log.info('redis subscribed', { patterns: this.patterns, channels: count });
    });

    this.sub.on('pmessage', (pattern, channel, message) => {
      this.count++;
      let payload;
      try {
        payload = JSON.parse(message);
      } catch {
        return; // ignore non-JSON
      }
      Promise.resolve(this.onMessage({ type: 'data', channel, pattern, payload })).catch((e) =>
        log.error('onMessage error', { err: e.message }),
      );
    });
  }

  stop() {
    if (this.sub) this.sub.disconnect();
  }
}
