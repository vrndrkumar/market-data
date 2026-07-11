// Minimal structured logger (no deps). JSON lines to stdout.
const levels = { debug: 10, info: 20, warn: 30, error: 40 };
const min = levels[(process.env.LOG_LEVEL || 'info').toLowerCase()] ?? 20;

function emit(level, msg, extra) {
  if (levels[level] < min) return;
  const rec = { t: new Date().toISOString(), level, msg, ...(extra || {}) };
  const line = JSON.stringify(rec);
  if (level === 'error' || level === 'warn') process.stderr.write(line + '\n');
  else process.stdout.write(line + '\n');
}

export const log = {
  debug: (m, e) => emit('debug', m, e),
  info: (m, e) => emit('info', m, e),
  warn: (m, e) => emit('warn', m, e),
  error: (m, e) => emit('error', m, e),
};
