// Thin Fyers REST client for live quotes (and future direct-from-Fyers reads).
//
// Auth model mirrors the backfill scripts:
//   * apiKey (app_id) is STATIC   -> env FYERS_API_KEY, else apiKey in fyers.json
//   * access_token ROTATES daily  -> env FYERS_ACCESS_TOKEN, else fetched from
//     MySQL via getAccessToken(). Cached in-memory with a short TTL so a busy
//     quotes endpoint doesn't hit MySQL on every request.
//
// NOTE: Fyers symbols are NOT hand-built here — the correct name comes from the
// Redis symbol master (see src/master.js -> fyersFromMaster). This module only
// talks to the Fyers REST API.
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { getAccessToken } from './fyers_auth.js';
import { log } from './logger.js';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const FYERS_QUOTES_URL = 'https://api-t1.fyers.in/data/quotes';

// -------------------------------------------------- credentials (cached) ----
let _apiKey = null;
function apiKey() {
  if (_apiKey) return _apiKey;
  _apiKey = process.env.FYERS_API_KEY || '';
  if (!_apiKey) {
    try {
      const c = JSON.parse(readFileSync(join(ROOT, 'fyers.json'), 'utf8'));
      _apiKey = c.apiKey || '';
    } catch { /* fyers.json optional */ }
  }
  if (!_apiKey) throw new Error('apiKey missing: set FYERS_API_KEY or apiKey in fyers.json');
  return _apiKey;
}

const TOKEN_TTL_MS = Number(process.env.FYERS_TOKEN_TTL_MS || 5 * 60 * 1000);
let _tok = { value: null, ts: 0 };
async function accessToken() {
  const now = Date.now();
  if (_tok.value && now - _tok.ts < TOKEN_TTL_MS) return _tok.value;
  const value = process.env.FYERS_ACCESS_TOKEN || (await getAccessToken());
  _tok = { value, ts: now };
  return value;
}

// -------------------------------------------------------------- quotes ------
// Fetch live quotes for one or more Fyers symbols. Returns the raw Fyers JSON
// body plus the HTTP status, so the route can proxy it faithfully.
export async function fetchQuotes(fySymbols, { timeoutMs = 10_000 } = {}) {
  const key = apiKey();
  const token = await accessToken();
  const url = new URL(FYERS_QUOTES_URL);
  url.searchParams.set('symbols', fySymbols.join(','));

  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      headers: {
        Authorization: `${key}:${token}`,
        // Fyers sits behind Cloudflare, which 429/403s requests that lack a
        // browser-like User-Agent. Send realistic client headers.
        'User-Agent': process.env.FYERS_USER_AGENT
          || 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36',
        Accept: 'application/json',
      },
      signal: ctrl.signal,
    });
    let body = null;
    try { body = await res.json(); } catch { /* non-JSON error page */ }
    // A 401 usually means the cached token went stale mid-day; drop it so the
    // next call refetches from MySQL.
    if (res.status === 401) _tok = { value: null, ts: 0 };
    return { status: res.status, body };
  } catch (e) {
    log.warn('fyers quotes request failed', { err: e.message });
    throw e;
  } finally {
    clearTimeout(timer);
  }
}
