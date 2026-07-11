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

function toMinutes(hhmm) {
  const [h, m] = hhmm.split(':').map(Number);
  return h * 60 + m;
}

const START = toMinutes(config.session.start); // 09:15 -> 555
const END = toMinutes(config.session.end); // 15:30 -> 930

// Regular session only. Close candle at END; first tick at/after START opens.
export function inSession(date) {
  const mo = minutesOfDayIST(date);
  return mo >= START && mo < END;
}

// Floor a Date to its 1-minute UTC boundary (minutes align across timezones).
export function minuteBucket(date) {
  return new Date(Math.floor(date.getTime() / 60_000) * 60_000);
}
