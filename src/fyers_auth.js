// Fyers access-token provider.
// The access_token rotates daily (refreshed in the DB ~09:10 IST by an external
// process), so it is NEVER hardcoded — every Fyers script reads the current
// token from MySQL at runtime:
//
//   SELECT login_token FROM user_broker WHERE user_id = ? AND broker_name = 'FYERS'
//   -> login_token is JSON: { "access_token": "...", "refresh_token": "...", ... }
//
// The static apiKey (app_id) stays in config (FYERS_API_KEY / fyers.json).
import 'dotenv/config';
import mysql from 'mysql2/promise';

// Optional `userId` overrides FYERS_USER_ID — lets one service (e.g. the chain
// capture) authenticate as a different Fyers account to spread the rate limit.
export async function getAccessToken(userId = Number(process.env.FYERS_USER_ID || 32)) {
  const brokerName = process.env.FYERS_BROKER_NAME || 'FYERS';

  const conn = await mysql.createConnection({
    host: process.env.MYSQL_HOST || '127.0.0.1',
    port: Number(process.env.MYSQL_PORT || 3306),
    user: process.env.MYSQL_USER || 'root',
    password: process.env.MYSQL_PASSWORD || '',
    database: process.env.MYSQL_AUTH_DB || process.env.MYSQL_DB || 'knowingly_trade',
  });
  try {
    const [rows] = await conn.query(
      'SELECT login_token FROM user_broker WHERE user_id = ? AND broker_name = ? LIMIT 1',
      [userId, brokerName],
    );
    if (!rows.length) throw new Error(`no ${brokerName} row in user_broker for user_id=${userId}`);

    // login_token may be a JSON column (already an object) or a text column (string).
    const lt = rows[0].login_token;
    const obj = typeof lt === 'string' ? JSON.parse(lt) : lt;
    const token = obj && obj.access_token;
    if (!token) throw new Error('login_token JSON has no access_token');
    return token;
  } finally {
    await conn.end();
  }
}
