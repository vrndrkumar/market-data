import { config } from './config.js';

// Extract HH:MM (24h) in the session timezone for a given Date.
const fmt = new Intl.DateTimeFormat('en-GB', {
  timeZone: config.session.tz,
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});

function minutesOfDayIST(date) {
  const parts = fmt.formatToParts(date);
  const h = Number(parts.find((p) => p.type === 'hour').value);
  const m = Number(parts.find((p) => p.type === 'minute').value);
  return h * 60 + m;
}

// Weekday (Mon..Sun) in the session timezone.
const wdFmt = new Intl.DateTimeFormat('en-US', {
  timeZone: config.session.tz,
  weekday: 'short',
});
const WEEKEND = new Set(['Sat', 'Sun']);

function toMinutes(hhmm) {
  const [h, m] = hhmm.split(':').map(Number);
  return h * 60 + m;
}

const START = toMinutes(config.session.start); // 09:15 -> 555
const END = toMinutes(config.session.end); // 15:40 (CAS) -> 940

// Is `date` a real trading day? NSE/BSE trade Mon-Fri; weekends host mock/test
// sessions that publish junk data, so (when tradingDaysOnly) we treat Sat/Sun
// as non-trading. Holidays are not modeled here — the upstream feed simply
// carries no real ticks on those days.
export function isTradingDay(date = new Date()) {
  if (!config.session.tradingDaysOnly) return true;
  return !WEEKEND.has(wdFmt.format(date));
}

// Regular session only, on trading days. Close candle at END; first tick
// at/after START opens. Weekends are rejected outright so mock-session ticks
// never enter the store.
export function inSession(date) {
  if (!isTradingDay(date)) return false;
  const mo = minutesOfDayIST(date);
  return mo >= START && mo < END;
}

// Floor a Date to its 1-minute UTC boundary (minutes align across timezones).
export function minuteBucket(date) {
  return new Date(Math.floor(date.getTime() / 60_000) * 60_000);
}
