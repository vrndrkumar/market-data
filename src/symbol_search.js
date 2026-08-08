// Typeahead symbol search — optimized for per-keypress latency.
//
// Instruments are a small, slowly-growing dimension table (indices, futures,
// equities, and every option contract). We load them ONCE into memory, build a
// pre-lowercased "haystack" per instrument, and answer each query with a single
// in-memory pass + a bounded top-K selection. No DB round-trip per keystroke.
//
// Matching: the query is split into tokens; ALL tokens must appear as substrings
// of the haystack (AND semantics), so "nifty index" only matches instruments
// whose text contains both "nifty" and "index" (→ the index, not options).
//
// Ranking (higher = better): instrument-type weight (INDEX > FUTURE > EQUITY >
// OPTION) + exact/prefix bonuses on the primary name + earliest-match position +
// a shorter-symbol bonus, with expiry/strike tie-breaks for options.

import { query } from './db.js';
import { log } from './logger.js';

const MON = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'];

// Type weight (base relevance) + the search keywords that describe each type,
// so "nifty index", "reliance stock", "bank future", "nifty call" all work.
function typeInfo(t) {
  switch (String(t || '').toUpperCase()) {
    case 'INDEX': return { weight: 500, words: 'index indices' };
    case 'FUTURE':
    case 'FUT':
    case 'FUTIDX':
    case 'FUTSTK': return { weight: 320, words: 'future fut futures' };
    case 'EQUITY':
    case 'STOCK':
    case 'EQ': return { weight: 260, words: 'stock equity eq share' };
    case 'OPTION':
    case 'OPT':
    case 'CE':
    case 'PE': return { weight: 0, words: 'option opt' };
    default: return { weight: 200, words: '' };
  }
}

const normalize = (s) => String(s || '').toLowerCase().replace(/[_]+/g, ' ').replace(/\s+/g, ' ').trim();

// Parse a 'YYYY-MM-DD' expiry string (DATE columns arrive as strings; see db.js)
// into calendar parts. Purely string-based, so no timezone can shift the day.
function expiryParts(expiry) {
  const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(expiry || ''));
  if (!m) return null;
  const [, yyyy, mm, dd] = m;
  return { dd, mon: MON[Number(mm) - 1], yyyy, yy: yyyy.slice(-2), ms: Date.parse(`${expiry}T00:00:00Z`) || 0 };
}

// Compact expiry label, e.g. "21JUL26".
function fmtExpiry(expiry) {
  const p = expiryParts(expiry);
  return p ? `${p.dd}${p.mon}${p.yy}` : null;
}

// Searchable expiry tokens: "21jul26 21 jul 2026".
function expiryTokens(expiry) {
  const p = expiryParts(expiry);
  return p ? `${p.dd}${p.mon}${p.yy} ${p.dd} ${p.mon} ${p.yyyy}` : '';
}

function optionSideWords(opt) {
  const o = String(opt || '').toUpperCase();
  if (o === 'CE') return 'ce call';
  if (o === 'PE') return 'pe put';
  return '';
}

// Human-friendly label for the dropdown.
function buildLabel(r) {
  const t = String(r.instrument_type || '').toUpperCase();
  if (t === 'INDEX') return r.display_name || `${r.underlying} Index`;
  if (t === 'OPTION') {
    const d = fmtExpiry(r.expiry) || '';
    const side = r.option_type === 'CE' ? 'CE' : r.option_type === 'PE' ? 'PE' : '';
    return `${r.underlying} ${d} ${r.strike ?? ''} ${side}`.replace(/\s+/g, ' ').trim();
  }
  if (t.startsWith('FUT')) {
    const d = fmtExpiry(r.expiry) || '';
    return `${r.underlying} ${d} FUT`.replace(/\s+/g, ' ').trim();
  }
  return r.display_name || r.symbol;
}

// One compact, searchable record per instrument.
function toEntry(r) {
  const info = typeInfo(r.instrument_type);
  const symLc = String(r.symbol).toLowerCase();
  const primary = normalize(r.display_name || r.underlying || r.symbol);
  const hay = normalize([
    r.symbol,
    r.display_name,
    r.underlying,
    info.words,
    optionSideWords(r.option_type),
    r.strike != null ? String(Number(r.strike)) : '',
    expiryTokens(r.expiry),
  ].join(' '));

  // Static base score: type weight, plus a "primary-ness" boost for shorter
  // symbols, plus (for options) a soft nearer-expiry preference.
  let base = info.weight + Math.max(0, 40 - Math.min(symLc.length, 40));
  const ep = expiryParts(r.expiry);
  let sortExpiry = ep ? ep.ms : 0;
  if (sortExpiry) {
    const days = (sortExpiry - Date.now()) / 86_400_000;
    base += days < 0 ? -40 : Math.max(0, 30 - days / 7); // expired sinks; nearer floats
  }

  return {
    symbol: r.symbol,
    type: r.instrument_type,
    underlying: r.underlying,
    expiry: fmtExpiry(r.expiry), // e.g. "21JUL26" (null for non-dated)
    optionType: r.option_type,
    strike: r.strike,
    name: buildLabel(r),
    // precomputed lowercase fields for matching / ranking
    hay,
    primary,
    symLc,
    undLc: r.underlying ? String(r.underlying).toLowerCase() : '',
    base,
    sortExpiry,
  };
}

// Score an entry against the (already-normalized) query + its tokens. Assumes
// the AND-substring gate already passed. `firstPos` = position of token[0].
function scoreEntry(e, q, tokens, firstPos) {
  let s = e.base;
  if (e.undLc === q || e.primary === q || e.symLc === q) s += 1000; // exact
  if (e.primary.startsWith(q)) s += 400;
  if (e.undLc && e.undLc.startsWith(tokens[0])) s += 220;
  if (e.symLc.startsWith(q)) s += 150;
  for (const t of tokens) {
    if (e.hay.startsWith(t) || e.hay.includes(' ' + t)) s += 40; // word-boundary hit
  }
  s += Math.max(0, 60 - firstPos); // earlier match = better
  return s;
}

// a is "better" than b (for descending relevance) — with deterministic ties.
function better(a, b) {
  if (a.score !== b.score) return a.score > b.score;
  const ea = a.e, eb = b.e;
  if (ea.base !== eb.base) return ea.base > eb.base;
  const xa = ea.sortExpiry || Infinity, xb = eb.sortExpiry || Infinity; // sooner first (indices=Inf sink below dated? keep stable)
  if (xa !== xb) return xa < xb;
  if (ea.symLc.length !== eb.symLc.length) return ea.symLc.length < eb.symLc.length;
  return ea.symLc < eb.symLc;
}

// Bounded top-K: keeps only the K best seen, O(N) typical (O(K) only on replace).
class TopK {
  constructor(k) { this.k = k; this.arr = []; this.worst = null; }
  _recomputeWorst() {
    let w = this.arr[0];
    for (let i = 1; i < this.arr.length; i++) if (better(w, this.arr[i])) w = this.arr[i];
    this.worst = w;
  }
  offer(item) {
    if (this.arr.length < this.k) {
      this.arr.push(item);
      if (this.arr.length === this.k) this._recomputeWorst();
      return;
    }
    if (better(item, this.worst)) {
      const i = this.arr.indexOf(this.worst);
      this.arr[i] = item;
      this._recomputeWorst();
    }
  }
  sorted() { return this.arr.sort((a, b) => (better(a, b) ? -1 : better(b, a) ? 1 : 0)); }
}

class SymbolSearch {
  constructor() { this.entries = []; this.maxId = 0; this.ready = false; }

  async _fetchRows(where, params) {
    const { rows } = await query(
      `SELECT instrument_id, symbol, instrument_type, underlying, expiry::text AS expiry,
              option_type, strike, display_name
         FROM instruments ${where}`, params,
    );
    return rows;
  }

  // Build the in-memory index from an array of instrument rows (used by reload
  // and by tests / alternate sources).
  loadFromRows(rows) {
    this.entries = rows.map(toEntry);
    this.maxId = rows.reduce((m, r) => Math.max(m, Number(r.instrument_id || 0)), 0);
    this.ready = true;
  }

  // Full (re)load — used at startup and periodically to pick up edits.
  async reload() {
    const rows = await this._fetchRows('', []);
    this.loadFromRows(rows);
    log.info('symbol-search loaded', { instruments: this.entries.length });
  }

  // Cheap incremental refresh — append only newly-created instruments.
  async refreshNew() {
    const rows = await this._fetchRows('WHERE instrument_id > $1', [this.maxId]);
    if (!rows.length) return 0;
    for (const r of rows) this.entries.push(toEntry(r));
    this.maxId = rows.reduce((m, r) => Math.max(m, Number(r.instrument_id)), this.maxId);
    log.info('symbol-search appended', { added: rows.length, total: this.entries.length });
    return rows.length;
  }

  async init({ refreshMs = 120_000, fullReloadMs = 1_800_000 } = {}) {
    await this.reload();
    this._t1 = setInterval(() => this.refreshNew().catch((e) => log.error('symbol-search refresh', { err: e.message })), refreshMs);
    this._t2 = setInterval(() => this.reload().catch((e) => log.error('symbol-search reload', { err: e.message })), fullReloadMs);
    this._t1.unref?.(); this._t2.unref?.();
  }

  search(qRaw, { limit = 20, type = null, underlying = null } = {}) {
    const q = normalize(qRaw);
    if (!q) return [];
    const tokens = q.split(' ').filter(Boolean);
    const tok0 = tokens[0];
    const typeF = type ? String(type).toUpperCase() : null;
    const undF = underlying ? String(underlying).toLowerCase() : null;
    const k = Math.min(Math.max(Number(limit) || 20, 1), 50);
    const top = new TopK(k);

    for (const e of this.entries) {
      if (typeF && String(e.type).toUpperCase() !== typeF) continue;
      if (undF && e.undLc !== undF) continue;
      const firstPos = e.hay.indexOf(tok0); // cheapest gate first
      if (firstPos < 0) continue;
      let ok = true;
      for (let i = 1; i < tokens.length; i++) {
        if (e.hay.indexOf(tokens[i]) < 0) { ok = false; break; }
      }
      if (!ok) continue;
      top.offer({ e, score: scoreEntry(e, q, tokens, firstPos) });
    }
    return top.sorted().map((x) => ({
      symbol: x.e.symbol,
      name: x.e.name,
      type: x.e.type,
      underlying: x.e.underlying,
      expiry: x.e.expiry,
      optionType: x.e.optionType,
      strike: x.e.strike,
    }));
  }
}

export const symbolSearch = new SymbolSearch();
