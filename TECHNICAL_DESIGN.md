# market-data — Technical Design & Operations Manual

**Version:** 1.0
**Scope:** Live market-data ingestion service + Fyers historical backfill utility, both writing to one unified TimescaleDB.
**Audience:** A developer new to the project who needs to understand, deploy, run, and operate the entire system without further clarification.

---

## Table of contents

1. System overview
2. Architecture & design principles
3. Project structure
4. Configuration & credentials
5. Database schema & storage format
6. Live ingestion service
7. Fyers History API — complete reference
8. Symbol conversion rules
9. Historical backfill utility
10. End-to-end data flow
11. Logging
12. Build & deployment
13. Running the system
14. Verification
15. Troubleshooting guide
16. Validation & testing checklist
17. Appendices

---

## 1. System overview

The platform provides **OHLCV candle data for any timeframe** (1m, 3m, 5m, 15m, 30m, 1h, 4h, daily, or arbitrary) for NSE/BSE indices and their full option chains, serving both **live trading** (during market hours) and **historical/backtesting** (after hours), through a single HTTP API backed by one TimescaleDB.

There are two independent data producers writing into the **same** database schema:

- **Live ingestion service** — subscribes to a real-time WebSocket (`wss://api.vtrader.in`), receives tick-by-tick data for indices (`INDEX_TICK_*`) and option chains (`OPTION_CHAIN_*`), and builds 1-minute candles in real time.
- **Historical backfill utility** — a standalone script that pulls historical candles from the **Fyers History API** and writes them into the same tables, so historical and live data are indistinguishable.

A single **candle API** reads from the database and serves any requested timeframe by rolling up 1-minute candles on demand.

**Instruments covered initially:** NIFTY, BANKNIFTY, SENSEX indices and every CE/PE option contract on their chains. The pipeline is **symbol-agnostic**: any new strike/expiry auto-registers on first sighting; no per-symbol code exists anywhere.

---

## 2. Architecture & design principles

### 2.1 Core principle — "ticks are the log, candles are a deterministic projection"

The live path treats the `ticks` table as a durable, append-only write-ahead log. Candles are a **pure function** of those ticks, written with idempotent UPSERTs. This single decision provides:

- **Exactly-once semantics** — at-least-once processing + idempotent upsert = effectively exactly-once. Reprocessing the same ticks always yields identical candles.
- **Free crash recovery** — after any restart, candles are rebuilt by re-running the projection over the tick log.
- **No duplicate candles** — candles are keyed on `(instrument_id, bucket_start)`; recomputation overwrites in place.

### 2.2 One source of truth: 1-minute candles

Only **1-minute** candles are materialized (`candles_1m`). Every higher/other timeframe is derived **on demand** from the 1-minute rows via SQL (`get_candles`), session-anchored to the 09:15 IST open. Rolling up ~375 rows/instrument/day is cheap, supports arbitrary timeframes, and avoids ever scanning raw ticks per request.

The historical backfill also writes 1-minute candles into `candles_1m`, so the same rollup serves historical data. (Non-1-minute Fyers resolutions, if ever imported, land in auto-created sibling tables `candles_<tf>`.)

### 2.3 High-level diagram

```
 LIVE PATH
   wss://api.vtrader.in
     INDEX_TICK_*  ─┐
     OPTION_CHAIN_* ┘
            │  tick-by-tick
            ▼
   normalize + dedup ─▶ ticks (hypertable, source of truth)
            │                     │
            │        deterministic SQL projection (every 2s + on boot)
            │                     ▼
            └──────────▶ candles_1m (hypertable, materialized)
                                  │
                                  ▼   get_candles(symbol, tf, from, to, limit)
                          any timeframe  ──▶  Candle API (:8080)  ──▶ strategies

 HISTORICAL PATH
   Fyers History API ─▶ fyers_backfill.js ─▶ candles_1m (same table)
   (symbol convert, chunk, throttle, retry, resume, upsert)
```

### 2.4 Processes

| Process | Command | Role | Restart policy |
|---|---|---|---|
| Engine | `node src/index.js` | Live ingest + candle projection + recovery | systemd `Restart=always` |
| API | `node src/api.js` | Serve candles for any timeframe | systemd `Restart=always` |
| Backfill | `node scripts/fyers_backfill.js` | One-off historical import (manual) | n/a (run on demand) |
| EOD (optional) | `node src/eod.js` | After-close finalize + verify pass | systemd timer 15:45 IST (not enabled by default) |

---

## 3. Project structure

```
market-data/
├── package.json                  # scripts: engine, api, migrate, backfill, test
├── .env                          # runtime config + DB creds (NOT committed)
├── .env.example                  # template for .env
├── fyers.json                    # Fyers API credentials (NOT committed)
├── fyers.json.example            # template for fyers.json
├── Dockerfile                    # container build (alternative to systemd)
├── docker-compose.yml            # migrate + engine + api containers
│
├── sql/
│   ├── 001_schema.sql            # instruments, ticks + candles_1m hypertables,
│   │                             #   dedup indexes, compression/retention policies
│   ├── 002_functions.sql         # resolve_instrument(), get_candles() rollup
│   ├── 003_oi.sql                # adds oi column to existing DBs (idempotent)
│   └── 004_rollup.sql            # materialized rollup tables + refresh_rollups()
│
├── src/
│   ├── config.js                 # loads .env into a typed config object
│   ├── logger.js                 # minimal JSON-lines logger
│   ├── db.js                     # pg Pool + query/tx helpers
│   ├── instruments.js            # symbol-agnostic registry (parse + upsert + cache)
│   ├── session.js                # 09:15–15:30 IST session filter + minute bucketing
│   ├── normalizer.js             # raw WS message -> normalized tick (validate/dedup)
│   ├── wsClient.js               # resilient WebSocket (reconnect, heartbeat, resubscribe)
│   ├── writer.js                 # batched idempotent tick inserts
│   ├── projector.js              # deterministic ticks -> candles_1m projection + recovery
│   ├── timeframe.js              # timeframe token -> Postgres INTERVAL
│   ├── api.js                    # Fastify candle API
│   ├── migrate.js                # applies sql/*.sql, creates DB if missing
│   └── eod.js                    # optional end-of-day finalize + verify
│
├── scripts/
│   ├── fyers_backfill.js         # THE historical backfill utility (single file)
│   ├── backfill_options.js       # driver: enumerate option contracts (ATM band) + backfill each
│   ├── backfill_stocks.js        # driver: read MySQL stock_mstr + backfill each equity 15m
│   ├── rollup.js                 # one-time populate of materialized rollup tables from 1m history
│   ├── rollup_stocks.js          # populate stock rollups (30m/1h/4h/1d) from the 15m base
│   ├── confirm_service.js       # per-minute Fyers-exact 1m for traded symbols (NIFTY/SENSEX + ATM±1)
│   ├── eod_backfill.js          # EOD: index+option Fyers 1m (ATM±20, remaining expiries) + rollups
│   ├── fyers_auth.js (src/)     # reads the daily Fyers access_token from MySQL user_broker
│   ├── enrich_oi.js              # EOD Open-Interest enrichment for the day's options
│   ├── probe.js                  # WS feed probe (prints raw ticks + session decision)
│   ├── testIngest.js             # one-shot end-to-end tick ingest test
│   └── seedTest.js               # synthetic timeframe-rollup correctness test
│
├── deploy/
│   ├── install.sh                # one-command server install (deps, migrate, systemd)
│   ├── market-data-engine.service.tmpl
│   ├── market-data-api.service.tmpl
│   ├── market-data-eod.service.tmpl
│   └── market-data-eod.timer
│
├── test/
│   └── aggregator.test.js        # pure-logic unit tests
│
├── README.md                     # quick start
├── RUNBOOK.md                    # Monday production runbook
└── TECHNICAL_DESIGN.md           # this document
```

---

## 4. Configuration & credentials

There are **two** configuration files. Neither is committed to source control.

### 4.1 `.env` — runtime config + database credentials

Read by `src/config.js` (via `dotenv`) for the engine, API, migrate, EOD, and by `scripts/fyers_backfill.js` for its DB connection.

| Variable | Example | Meaning |
|---|---|---|
| `PGHOST` | `164.52.201.122` (or `127.0.0.1` on the DB host) | TimescaleDB host |
| `PGPORT` | `5432` | DB port |
| `PGDATABASE` | `vtrader` | Database name |
| `PGUSER` | `vtrader` | DB user |
| `PGPASSWORD` | `"Vtrader@#2026"` | DB password — **must be quoted** if it contains `#` or `@` |
| `PG_POOL_MAX` | `10` | Max pooled connections |
| `WS_URL` | `wss://api.vtrader.in` | Live market-data WebSocket |
| `WS_CHANNELS` | `INDEX_TICK_NIFTY,...,OPTION_CHAIN_SENSEX` | Comma-separated channels to subscribe |
| `SESSION_START` | `09:15` | Session open (IST) |
| `SESSION_END` | `15:30` | Session close (IST) |
| `SESSION_TZ` | `Asia/Kolkata` | Session timezone (IST, no DST) |
| `TICK_FLUSH_MS` | `250` | Tick batch flush interval (smaller = less loss on hard crash) |
| `FORMING_FLUSH_MS` | `2000` | How often the forming candle is recomputed/persisted |
| `DROP_TICKS_OUTSIDE_SESSION` | `true` | Discard ticks outside 09:15–15:30 (production = true) |
| `API_PORT` | `8080` | Candle API port |
| `API_HOST` | `0.0.0.0` | Candle API bind address |
| `MYSQL_HOST`/`MYSQL_PORT`/`MYSQL_DB`/`MYSQL_USER`/`MYSQL_PASSWORD` | `164.52.201.122`/`3306`/`knowingly_trade`/`root`/… | Stock master DB (for `backfill-stocks`) |

> **Gotcha:** `dotenv` treats an unquoted `#` as the start of a comment. `PGPASSWORD=Vtrader@#2026` silently becomes `Vtrader@`. Always quote passwords containing special characters: `PGPASSWORD="Vtrader@#2026"`.

### 4.2 `fyers.json` — Fyers API credentials

Read only by `scripts/fyers_backfill.js` (path configurable via `--config`, default `fyers.json`). The script performs **no login, OTP, or token generation** — it uses the provided `access_token` as-is.

```json
{
  "access_token": "<your access token>",
  "userId": "XV00439",
  "apiKey": "<api-key>",
  "secretKey": "<secret key>",
  "maxRequestsPerSecond": 3,
  "maxRetries": 5
}
```

| Field | Used for |
|---|---|
| `access_token` | Bearer part of the Fyers auth header |
| `apiKey` | The Fyers **app_id**; first part of the auth header |
| `userId`, `secretKey` | Stored for completeness; not used by the History API calls |
| `maxRequestsPerSecond` | Client-side throttle (default 3) |
| `maxRetries` | Max retry attempts per request (default 5) |

The Fyers auth header is constructed as: `Authorization: <apiKey>:<access_token>`.

**Access token is NOT hardcoded.** It rotates daily (refreshed in the DB ~09:10
IST by an external process). Every Fyers script reads it fresh at runtime from
MySQL via `src/fyers_auth.js`:
```sql
SELECT login_token FROM user_broker WHERE user_id = 32 AND broker_name = 'FYERS';
-- login_token is JSON: {"access_token":"…","refresh_token":"…","s":"ok"}
```
The static `apiKey` (app_id) comes from `FYERS_API_KEY` (env) or `fyers.json`.
Drivers (`backfill_options`, `backfill_stocks`, `enrich_oi`, EOD) fetch the token
**once** and pass it to the per-symbol workers via `FYERS_ACCESS_TOKEN`, so it's a
single DB read per run and always current. Config: `FYERS_USER_ID` (32),
`FYERS_BROKER_NAME` (FYERS), `MYSQL_AUTH_DB` (defaults to `MYSQL_DB`).

---

## 5. Database schema & storage format

Defined in `sql/001_schema.sql` and `sql/002_functions.sql`. Requires the **TimescaleDB** extension.

### 5.1 `instruments` — registry (dimension table)

Auto-populated on first sighting of any symbol. Nothing downstream branches on these attributes — they are metadata only.

| Column | Type | Notes |
|---|---|---|
| `instrument_id` | BIGINT identity PK | Surrogate key used everywhere downstream |
| `symbol` | TEXT UNIQUE | Natural key. Options: `NIFTY_28JUL26_PE_24500`. Indices: `INDEX_NIFTY` |
| `instrument_type` | TEXT | `INDEX` \| `OPTION` \| `EQUITY` |
| `underlying` | TEXT | `NIFTY` / `BANKNIFTY` / `SENSEX` … |
| `expiry` | DATE | Options only |
| `option_type` | TEXT | `CE` / `PE` (options only) |
| `strike` | NUMERIC | Options only |
| `display_name` | TEXT | Human-readable |
| `first_seen`, `last_seen` | TIMESTAMPTZ | Bookkeeping |

### 5.2 `ticks` — durable write-ahead log (source of truth)

Hypertable partitioned on `ts` (1-day chunks).

| Column | Type | Notes |
|---|---|---|
| `instrument_id` | BIGINT FK | |
| `ts` | TIMESTAMPTZ | From `exchange_timestamp` (epoch ms) |
| `ltp` | DOUBLE PRECISION | Last traded price (drives OHLC) |
| `cum_volume` | BIGINT | Cumulative session volume (NULL for indices) |
| `recv_at` | TIMESTAMPTZ | Server receive time |

- **Dedup:** unique index `uq_ticks_dedup (instrument_id, ts, ltp, COALESCE(cum_volume,-1))`. Inserts use `ON CONFLICT DO NOTHING`, so snapshot repeats and post-crash replays collapse to a single row.
- **Retention:** compressed after 1 day, dropped after 7 days (candles carry everything needed after that).

### 5.3 `candles_1m` — materialized 1-minute candles (canonical)

Hypertable partitioned on `bucket_start` (7-day chunks). Written by **both** the live projector and the historical backfill.

| Column | Type | Notes |
|---|---|---|
| `instrument_id` | BIGINT FK | |
| `bucket_start` | TIMESTAMPTZ | Minute boundary (UTC internally) |
| `open` / `high` / `low` / `close` | DOUBLE PRECISION | First / max / min / last LTP in the minute |
| `volume` | BIGINT | Per-minute volume (cumulative delta; 0 for indices) |
| `oi` | BIGINT (nullable) | Open interest (F&O only). NULL for live/index candles until enriched from Fyers |
| `tick_count` | INTEGER | Ticks in the minute (0 for historical/backfilled rows) |
| `is_final` | BOOLEAN | `false` while forming, `true` once the minute is closed |
| `updated_at` | TIMESTAMPTZ | Last write |

- **Idempotency key:** unique index `uq_candles_1m (instrument_id, bucket_start)`; all writes are UPSERTs.
- **Retention:** kept indefinitely; compressed after 14 days.

### 5.4 `candles_<tf>` — auto-created sibling tables (non-1m historical)

If the backfill imports a non-1-minute Fyers resolution, it auto-creates a table with the same structure (e.g., `candles_5m`, `candles_1d`, `candles_1w`, `candles_1mo`) as a hypertable with the same unique key. Used only for directly-imported higher-timeframe history; the live path never writes here.

### 5.4b Materialized rollup tables (`sql/004_rollup.sql`) — performance

To keep wide-range and "latest N" queries fast as history grows, the common
timeframes are **precomputed** into sibling hypertables: `candles_5m`,
`candles_15m`, `candles_30m`, `candles_60m` (1h), `candles_240m` (4h),
`candles_1d`. Each has the same structure as `candles_1m` (incl. `oi`) and the
same `(instrument_id, bucket_start)` unique index.

- `refresh_rollups(p_from, p_to)` rebuilds all rollup tables for a window from
  `candles_1m` (session-anchored, first/last/max/min/sum, `oi` = last in bucket),
  via idempotent UPSERT.
- **Live:** the engine calls `refresh_rollups(session_start, now)` every ~60s
  (`ROLLUP_REFRESH_MS`), so 5m…1d stay current intraday.
- **Historical:** `scripts/rollup.js` (`npm run rollup`) populates them from the
  full 1m history, month by month.
- **API routing:** standard timeframes read directly from these tables (indexed
  range scan / latest-N — a few ms); arbitrary timeframes (2m, 3m, 45m) still
  roll up on demand from `candles_1m` via `get_candles()`.

`candles_1m` remains the single source of truth; the rollup tables are a
derived, always-reproducible cache.

### 5.4c Stocks (equities) — separate 15-minute base

Equities are a large, distinct universe, so they live in their **own** tables
(`sql/005_stocks.sql`), keeping the index/option tables lean:

- **Base = 15-minute** (`stock_candles_15m`), sourced **natively from Fyers**
  (`--resolution 15`) from 2020 — far smaller than 1m over long history.
- **Rollups** `stock_candles_30m/60m/240m/1d` are derived from the 15m base by
  `refresh_stock_rollups()`. Timeframes **below 15m are not available** for stocks.
- **No live pipeline** — stocks are backfilled at EOD (`backfill_stocks.js`),
  then rolled up (`rollup_stocks.js`).
- The stock list comes from **MySQL** (`stock_mstr`, active `EQUITY` rows); the
  driver converts each bare NSE symbol to `NSE:<SYM>-EQ`.
- **API routing:** a symbol whose `instrument_type = 'EQUITY'` is served from the
  `stock_candles_*` tables automatically (same `/candles` and `/data/candle`
  endpoints, same response format). Requesting a sub-15m timeframe for a stock
  returns an empty candle list.

### 5.5 `get_candles()` — the rollup function (`sql/002_functions.sql`)

```sql
get_candles(p_symbol TEXT, p_tf INTERVAL,
            p_from TIMESTAMPTZ DEFAULT NULL,
            p_to   TIMESTAMPTZ DEFAULT NULL,
            p_limit INTEGER    DEFAULT NULL)
```

Rolls up `candles_1m` into any timeframe:

- `open = first(open, bucket_start)`, `close = last(close, bucket_start)`, `high = max(high)`, `low = min(low)`, `volume = sum(volume)`.
- Buckets are anchored with `time_bucket(p_tf, bucket_start, origin)` where `origin = 2020-01-06 09:15:00+05:30`, so 30m/1h/4h/daily align to the **session open (09:15 IST)**, not the midnight clock.
- `is_final` per rolled bucket = all underlying 1m final **and** the bucket window has elapsed.
- `p_limit` returns the most recent N buckets.

`resolve_instrument(symbol)` maps a symbol string to `instrument_id`.

---

## 6. Live ingestion service

Entry point `src/index.js`. Long-lived process. Ingests ticks and maintains candles in real time.

### 6.1 Components & responsibilities

- **`wsClient.js` (`MarketSocket`)** — connects to `WS_URL`, subscribes to all `WS_CHANNELS`, sends `{"action":"subscribe","channel":...}`. Auto-reconnects with exponential backoff (1s → 30s), pings every 15s, and a watchdog forces a reconnect if no frame arrives for 45s. On reconnect it resubscribes; the gap is backfilled by dedup + replay.
- **`normalizer.js`** — converts a raw `{type:"data", payload:{...}}` message into a normalized tick `{instrumentId, symbol, ts, ltp, cumVolume}`. Rejects `ltp <= 0` / bad timestamps. Drops ticks outside the session when `DROP_TICKS_OUTSIDE_SESSION=true` (the check happens **before** instrument registration, so off-hours ticks never register a symbol).
- **`instruments.js`** — `describeInstrument(payload)` parses index vs option payloads into a descriptor; `getInstrumentId(desc)` upserts the registry row and caches `symbol → id`.
- **`writer.js` (`TickWriter`)** — buffers normalized ticks and flushes them every `TICK_FLUSH_MS` via a bulk `INSERT … SELECT unnest(...) ON CONFLICT DO NOTHING`. On flush failure the batch is re-queued (nothing lost until durably written).
- **`projector.js` (`Projector`)** — the deterministic ticks→candles_1m projection (see 6.2). Also exports `sessionStart()`.
- **`index.js`** — wires it together: recovery on boot, then live ingest with two timers (tick flush + candle recompute) and a graceful shutdown handler.

### 6.2 How a 1-minute candle is built

The projector recomputes candles directly from the tick log with one SQL statement:

1. Read ticks in a window (with a 5-minute backward margin so the first minute has its predecessor for the volume delta).
2. Per instrument, order ticks by `ts`; compute `vdelta` = tick-to-tick delta of `cum_volume` with a **reset guard** (if `cum_volume < prev`, treat as a new-session baseline → `vdelta = cum_volume`; NULL volume → 0).
3. Group by `instrument_id, time_bucket('1 minute', ts)`: `open=first(ltp)`, `high=max(ltp)`, `low=min(ltp)`, `close=last(ltp)`, `volume=sum(vdelta)`, `tick_count=count(*)`.
4. UPSERT into `candles_1m`; `is_final = (bucket_start + 1 min) <= finalizeBefore`, where `finalizeBefore = now − 3s` grace for late ticks.

### 6.3 Timers & lifecycle (`index.js`)

- **On boot — recovery:** `recoverSession()` recomputes **the entire current session** (`09:15 → now`) from the tick log before accepting live traffic. Idempotent, so it is always safe. If started pre-session it logs "pre-session boot; nothing to recover".
- **Tick flush timer** (`TICK_FLUSH_MS`, default 250ms) — flushes buffered ticks to `ticks`.
- **Recompute timer** (`FORMING_FLUSH_MS`, default 2000ms) — recomputes the trailing 3 minutes and upserts candles. This continuously updates the forming candle (`is_final=false`), finalizes matured ones, and self-heals late/out-of-order/duplicate ticks.
- **Stat timer** (30s) — logs `{buffered, written}`.
- **Graceful shutdown** (SIGINT/SIGTERM) — flushes the buffer and runs one final recompute (so deploys/restarts lose **zero** ticks), then closes the pool.

### 6.4 One record per minute

During the minute, a forming row exists (`is_final=false`) and updates every ~2s. When the minute closes (+3s grace) the **same** row is marked `is_final=true`. It is always an UPSERT on `(instrument_id, bucket_start)` — never a second row.

### 6.5 Edge cases handled

| Case | Handling |
|---|---|
| Duplicate ticks (snapshot repeats) | Unique tick index → `DO NOTHING` |
| Out-of-order / late ticks | Persisted to log; trailing recompute re-derives affected candles until the 3s finalize grace passes |
| No-trade minutes | No synthetic candle (real gaps); higher-TF rollups handle gaps |
| Market open / close | First tick opens; final partial minute is finalized by the timer even without new ticks |
| Cumulative volume reset | Reset guard yields non-negative per-minute volume |
| Index (no volume) | `cum_volume` NULL → per-minute volume 0 |
| WS disconnect | Auto-reconnect + resubscribe; gap backfilled by dedup |
| Hard crash | At most `TICK_FLUSH_MS` of unflushed ticks lost (feed does not replay); graceful restarts lose nothing |

---

## 7. Fyers History API — complete reference

Used **only** by the historical backfill utility.

### 7.1 Endpoint & authentication

```
GET https://api-t1.fyers.in/data/history
Header:  Authorization: <app_id>:<access_token>
```

- `app_id` is the Fyers **apiKey** from `fyers.json`.
- The utility builds the header as `Authorization: <apiKey>:<access_token>`. No login/OTP/refresh is performed.

### 7.2 Request parameters

| Parameter | Type | Required | Description |
|---|---|---|---|
| `symbol` | string | Yes | Fyers-formatted symbol, e.g. `NSE:SBIN-EQ`, `NSE:NIFTY50-INDEX`, `NSE:NIFTY26JUL24500PE` |
| `resolution` | string | Yes | Candle resolution (see 7.3) |
| `date_format` | int | Yes | `0` = epoch inputs; `1` = `yyyy-mm-dd` inputs. **The utility always uses `1`.** |
| `range_from` | string | Yes | Start date. `yyyy-mm-dd` (when `date_format=1`) or epoch (when `0`) |
| `range_to` | string | Yes | End date. Same format as `range_from` |
| `cont_flag` | int | No | `1` for continuous data / futures; otherwise empty. Utility sets it via `--cont` |
| `oi_flag` | int | No | `1` to include open interest as part of each candle (not used by this utility) |

### 7.3 Supported resolutions

| Resolution | Value | Table (if imported) |
|---|---|---|
| 5 seconds | `5S` | `candles_5s` |
| 10 seconds | `10S` | `candles_10s` |
| 15 seconds | `15S` | `candles_15s` |
| 30 seconds | `30S` | `candles_30s` |
| 45 seconds | `45S` | `candles_45s` |
| 1 minute | `1` | `candles_1m` (canonical — same as live) |
| 2 minute | `2` | `candles_2m` |
| 3 minute | `3` | `candles_3m` |
| 5 minute | `5` | `candles_5m` |
| 10 minute | `10` | `candles_10m` |
| 15 minute | `15` | `candles_15m` |
| 20 minute | `20` | `candles_20m` |
| 30 minute | `30` | `candles_30m` |
| 60 minute | `60` | `candles_60m` |
| 120 minute | `120` | `candles_120m` |
| 240 minute | `240` | `candles_240m` |
| Daily | `D` or `1D` | `candles_1d` |
| Weekly | `1W` | `candles_1w` |
| Monthly | `1M` | `candles_1mo` |

> Primary use is `1` (1-minute) into `candles_1m`; higher timeframes are normally derived by the API rather than imported.

### 7.4 Sample request (cURL)

```bash
curl --location --request GET \
'https://api-t1.fyers.in/data/history?symbol=NSE:SBIN-EQ&resolution=30&date_format=1&range_from=2021-01-01&range_to=2021-01-02&cont_flag=' \
--header 'Authorization: app_id:access_token'
```

More scenarios:

```bash
# 1-minute NIFTY index for one day
.../history?symbol=NSE:NIFTY50-INDEX&resolution=1&date_format=1&range_from=2026-07-10&range_to=2026-07-10&cont_flag=

# 1-minute option (monthly) for a range
.../history?symbol=NSE:NIFTY26JUL24500PE&resolution=1&date_format=1&range_from=2026-06-01&range_to=2026-06-30&cont_flag=

# Daily SENSEX index across years (≤366 days/request)
.../history?symbol=BSE:SENSEX-INDEX&resolution=1D&date_format=1&range_from=2024-01-01&range_to=2024-12-31&cont_flag=

# Futures / continuous series
.../history?symbol=NSE:NIFTY26JULFUT&resolution=5&date_format=1&range_from=2026-06-01&range_to=2026-06-30&cont_flag=1
```

### 7.5 Sample success response

```json
{
  "s": "ok",
  "candles": [
    [1621814400, 417.0, 419.2, 405.3, 412.05, 142964052],
    [1621900800, 415.1, 415.5, 408.5, 412.35,  56048127]
  ]
}
```

### 7.6 Response fields

| Field | Meaning |
|---|---|
| `s` | Status: `ok` (data), `no_data` (valid request, no candles), `error` |
| `candles` | Array of candle arrays, each `[timestamp, open, high, low, close, volume]` |
| `candles[i][0]` | **Timestamp** — Unix epoch **seconds**, candle start time |
| `candles[i][1]` | **Open** |
| `candles[i][2]` | **High** |
| `candles[i][3]` | **Low** |
| `candles[i][4]` | **Close** |
| `candles[i][5]` | **Volume** |
| `candles[i][6]` | **Open Interest** — present only when `oi_flag=1` (F&O symbols); each candle becomes a 7-element array `[ts,o,h,l,c,v,oi]` |
| `message` | Human-readable error text (present on `s:"error"`) |

> With `oi_flag=1`, a confirmed real response is `[[1783655100,444.00,458.05,425.45,426.50,51480,2407795], ...]` — the 7th value (`2407795`) is Open Interest. OI is the only field the History API exposes beyond OHLCV; there is no IV/greeks/bid-ask in history. OI is meaningful only for futures & options, not indices/equities.

### 7.7 Limits, rate limits & maximum date ranges

**API rate limits** (per API key):

| Window | Transactional APIs | Non-transactional APIs (incl. History) |
|---|---|---|
| Per second | 10 | 10 |
| Per minute | 200 | 200 |
| Per day | 10,000 | 100,000 |

**Maximum date range per request:**

| Resolution class | Max days/request |
|---|---|
| Intraday (`1,2,3,5,10,15,20,30,45,60,120,180,240`) | **100 days** |
| Daily / Weekly / Monthly (`1D,1W,1M`) | **366 days** |

**Other limits:**

- Historical data available from **03 July 2017**.
- Second-level history (`5S…45S`) available only for the **last 30 trading days**.
- Unlimited symbols/downloads per day (subject to the rate limits above).

**Client throttle:** the utility limits itself to `maxRequestsPerSecond` (default **3**, well under 10/s and 200/min).

### 7.8 Error responses & retry strategy

| Condition | Detection | Utility behavior |
|---|---|---|
| Success | HTTP 200 + `s:"ok"` | Use `candles` |
| No data | `s:"no_data"` or empty `candles` | Treated as success with 0 rows (not an error) |
| Rate limited | HTTP 429 | **Retry** with backoff; honors `Retry-After` header |
| Server error | HTTP ≥ 500 | **Retry** with exponential backoff |
| Network error / timeout (30s) | fetch throws / abort | **Retry** with backoff |
| Auth error | HTTP 401/403 or message matching `invalid/expired token` | **Fail fast** (no retry) — fix the token |
| Other Fyers error | `s:"error"` | Fail with the message |

**Backoff:** `min(30s, 1000ms · 2^(attempt−1)) + jitter`, up to `maxRetries` (default 5). On exhaustion the current chunk throws and the run stops; rerunning resumes from the DB high-water mark (see 9.4).

---

## 8. Symbol conversion rules

Centralized in `scripts/fyers_backfill.js` (`parseInternal()` → `toFyers()`). Converts our internal application format to the Fyers format before requests. Storage always uses the internal symbol, so imported data matches live exactly.

### 8.1 Internal formats

- **Index:** bare underlying — `NIFTY`, `BANKNIFTY`, `SENSEX`. Stored as `INDEX_<UNDERLYING>` (e.g., `INDEX_NIFTY`).
- **Option:** `UNDERLYING_DDMONYY_TYPE_STRIKE` — e.g., `NIFTY_28JUL26_PE_24500`. Stored verbatim.
- **Equity:** bare ticker — e.g., `SBIN`. Stored verbatim.

### 8.2 Index mapping

| Internal | Fyers | Stored symbol |
|---|---|---|
| `NIFTY` | `NSE:NIFTY50-INDEX` | `INDEX_NIFTY` |
| `BANKNIFTY` | `NSE:NIFTYBANK-INDEX` | `INDEX_BANKNIFTY` |
| `FINNIFTY` | `NSE:FINNIFTY-INDEX` | `INDEX_FINNIFTY` |
| `MIDCPNIFTY` | `NSE:MIDCPNIFTY-INDEX` | `INDEX_MIDCPNIFTY` |
| `SENSEX` | `BSE:SENSEX-INDEX` | `INDEX_SENSEX` |
| `BANKEX` | `BSE:BANKEX-INDEX` | `INDEX_BANKEX` |

### 8.3 Option mapping rules

1. **Exchange:** `BSE` for SENSEX/BANKEX underlyings, otherwise `NSE`.
2. **Weekly vs monthly:** an expiry is **monthly** if it is the last same-weekday slot of its month, detected as `day + 7 > days_in_month`; otherwise **weekly**.
3. **Monthly format:** `<EXCH>:<UND><YY><MON><STRIKE><CE|PE>` (3-letter month, e.g. `JUL`).
4. **Weekly format:** `<EXCH>:<UND><YY><M><DD><STRIKE><CE|PE>` where `<M>` is the month code: `1`–`9` for Jan–Sep, then `O`=Oct, `N`=Nov, `D`=Dec; `<DD>` is a 2-digit day.
5. **Option type suffix:** always `CE`/`PE`.

### 8.4 Worked examples

| Internal | Weekly/Monthly | Fyers |
|---|---|---|
| `NIFTY_28JUL26_PE_24500` | Monthly (28 is last Tue of Jul-26) | `NSE:NIFTY26JUL24500PE` |
| `NIFTY_14JUL26_PE_24500` | Weekly | `NSE:NIFTY2671424500PE` |
| `SENSEX_16JUL26_PE_78600` | Weekly | `BSE:SENSEX2671678600PE` |
| `SENSEX_30JUL26_PE_78600` | Monthly (30 is last Thu of Jul-26) | `BSE:SENSEX26JUL78600PE` |
| `SENSEX_16JUL26_PE_76200` | Weekly | `BSE:SENSEX2671676200PE` |

### 8.5 Overrides & caveats

- The weekly/monthly rule is **calendar-based** and does not account for a monthly expiry shifted earlier by a holiday (rare). Always verify with `--dry-run` before a large multi-year pull.
- `--fy-symbol NSE:...` overrides conversion entirely for one run (storage still uses `--symbol`).
- `--exchange NSE|BSE` overrides the exchange for equities/ambiguous cases.
- If a converted symbol returns `no_data`, the weekly/monthly guess was likely wrong — rerun that contract with `--fy-symbol`.

---

## 9. Historical backfill utility

`scripts/fyers_backfill.js` — a single, self-contained file. Imports Fyers history into the same schema as live.

### 9.1 CLI reference

```
node scripts/fyers_backfill.js --symbol <INTERNAL> --from <yyyy-mm-dd> --to <yyyy-mm-dd> [options]
```

| Flag | Default | Purpose |
|---|---|---|
| `--symbol` | (required) | Internal symbol to import |
| `--from`, `--to` | (required) | Inclusive date range (`yyyy-mm-dd`) |
| `--resolution` | `1` | Fyers resolution (see 7.3) |
| `--config` | `fyers.json` | Path to Fyers credentials file |
| `--fy-symbol` | (derived) | Override the Fyers symbol |
| `--exchange` | (derived) | Override exchange (`NSE`/`BSE`) for equities |
| `--cont` | off | Set `cont_flag=1` (futures/continuous) |
| `--oi` | off | Set `oi_flag=1`; store Open Interest with the candles (F&O) |
| `--oi-only` | off | Implies `--oi`; only `UPDATE` OI on existing rows (EOD enrichment; leaves OHLCV untouched) |
| `--dry-run` | off | Print converted symbol + chunk plan; no API/DB calls |
| `--restart` | off | Ignore DB high-water mark; re-import full range |
| `--no-overwrite` | off | `ON CONFLICT DO NOTHING` instead of overwrite |

`npm run backfill -- <flags>` is equivalent.

### 9.2 Workflow (per run)

1. Load `fyers.json`; compute throttle interval and retry budget.
2. `parseInternal(--symbol)` → descriptor; `toFyers()` (or `--fy-symbol`) → Fyers symbol; `resToTable()` → target table.
3. Ensure the target table exists (creates `candles_<tf>` if needed; `candles_1m` already exists).
4. Ensure the instrument is registered (`instruments` upsert).
5. **Resume:** unless `--restart`, look up the DB high-water mark and advance `from` (see 9.4).
6. Build the **chunk plan** (100-day intraday / 366-day daily windows).
7. For each chunk: throttle → fetch (with retry/backoff) → UPSERT candles → log counts.
8. Log a completion summary (downloaded, upserted, retries, elapsed).

### 9.3 Chunking

The requested range is split into windows no larger than the Fyers per-request limit for that resolution class, processed sequentially, and merged transparently in the database (each chunk simply upserts its rows). No manual chunking is required.

### 9.4 Resume / recovery (gap-aware)

Resume is **gap-aware** so the script manages missing data itself — you never need `--restart` or manual deletes for correctness:

- The utility looks at the existing coverage (`MIN`/`MAX(bucket_start)`) for the instrument within `[from, to]`.
- **Forward-fill mode:** if existing data starts at (within ~10 days of) the range start, the data is contiguous from the beginning, so it fast-forwards and resumes just after the last stored day (re-fetching that day; idempotent). This is the genuine "continue an interrupted run" case.
- **Gap-fill mode:** if existing data sits *later* in the range (a gap before it — e.g. only the last day is present), it imports the **full range** to fill the gap rather than skipping to the end.

So an interrupted run — network failure, API error, DB error, manual stop, server restart — is resumed by **re-running the same command**, and any missing span is filled. `--restart` still exists to force a full re-import regardless of coverage.

> Why this matters: an earlier version resumed purely from `MAX(bucket_start)`. If you'd already loaded only a recent day, a 2020→now request would jump to that last day and import nothing before it. The gap-aware logic imports the full range in that situation.

### 9.5 Duplicate prevention

Every candle table has a unique index on `(instrument_id, bucket_start)`. Inserts use `INSERT … ON CONFLICT (instrument_id, bucket_start) DO UPDATE` (overwrite; Fyers authoritative) or `DO NOTHING` with `--no-overwrite`. Running the same import any number of times can never create duplicate rows.

### 9.6 Storage mapping (Fyers candle → row)

| Fyers | Column | Notes |
|---|---|---|
| `candle[0]` (epoch s) | `bucket_start` | `to_timestamp(epoch)` (UTC) |
| `candle[1]` | `open` | |
| `candle[2]` | `high` | |
| `candle[3]` | `low` | |
| `candle[4]` | `close` | |
| `candle[5]` | `volume` | rounded to BIGINT |
| — | `tick_count` | `0` (unknown for historical) |
| — | `is_final` | `true` (historical candles are final) |

The result is byte-compatible with live 1-minute candles (aside from `tick_count`, which is metadata), so `get_candles` rolls historical and live data up identically.

### 9.7 Open Interest (OI)

OI is available **only** from Fyers history (`oi_flag=1`), and **only** for F&O contracts. The live tick feed carries no OI, so live-captured option candles have `oi = NULL` until enriched. Three flags control OI on the backfill:

- `--oi` — request `oi_flag=1`; store OI (candle `[6]`) alongside OHLCV on insert/upsert. Use for pure historical option backfills.
- `--oi-only` — implies `--oi`, but instead of upserting all columns it **only `UPDATE`s `oi` on existing rows** (never creates rows, never touches OHLCV). This is the EOD enrichment path over live-captured days. Resume-by-high-water-mark is disabled in this mode (it must revisit existing rows).
- Neither flag → OHLCV only; existing `oi` values are preserved (never nulled out) on overwrite.

**EOD enrichment (`scripts/enrich_oi.js`, `npm run enrich-oi`):** finds every `OPTION` instrument that has 1-minute candles for a date and runs the backfill in `--oi-only` mode for each, filling their OI. Idempotent and re-runnable.

```bash
# enrich today's option OI after close
node scripts/enrich_oi.js
# a specific day, only rows still missing OI
node scripts/enrich_oi.js --date 2026-07-10 --only-missing
```

To automate it, point a systemd timer at `enrich_oi.js` (e.g. ~16:00 IST, after the market-data-eod finalize pass), the same way `market-data-eod.timer` is wired. The API returns `oi` in every candle (`{...,"v":...,"oi":...}`); higher-timeframe rollups take the **last** OI in the bucket (OI is a level, not additive).

---

## 10. End-to-end data flow

### 10.1 Live (WebSocket → TimescaleDB)

1. `MarketSocket` receives `{type:"data", channel, payload}` tick-by-tick.
2. `normalize()` validates, applies the session filter, resolves/creates the instrument, computes `{instrumentId, ts, ltp, cumVolume}`.
3. `TickWriter` buffers it; every `TICK_FLUSH_MS` the buffer is bulk-inserted into `ticks` (dedup via unique index).
4. Every `FORMING_FLUSH_MS` the `Projector` recomputes the trailing 3 minutes from `ticks` and UPSERTs `candles_1m` (forming rows `is_final=false`; matured rows `is_final=true`).
5. The API rolls `candles_1m` up to the requested timeframe with `get_candles`.

### 10.2 Historical (Fyers → TimescaleDB)

1. `fyers_backfill.js` converts the internal symbol to Fyers, plans chunks, and fetches candles per chunk (throttled + retried).
2. Each candle array is mapped to a `candles_1m` row (`is_final=true`, `tick_count=0`).
3. Rows are UPSERTed on `(instrument_id, bucket_start)` — idempotent, resumable.
4. The **same** API and `get_candles` serve this data with no distinction from live.

---

## 11. Logging

All processes log **structured JSON lines** to stdout/stderr (captured by systemd's journal in production).

**Engine** emits: `candle engine starting`, `session recovery complete {buckets, since}`, `ws connecting/connected`, `ws closed/error/reconnect scheduled`, `engine stat {buffered, written}` (every 30s), `shutting down`, and error events (`tick flush failed`, `recompute recent failed`).

**API** emits: `candle API listening {port}` and error events.

**Backfill** emits one JSON line per event, including the required fields:

- `backfill start {symbol, internal, fyers, kind, resolution, table, range}`
- `chunk plan {chunks, days_per_chunk}`
- `resume {high_water_mark, resume_from}` (when resuming)
- `table ready {table}` (when a sibling table is created)
- `retry {attempt, status, s, backoff_ms}` (on transient failures)
- `chunk done {i, of, range, downloaded, upserted, skipped, retries}`
- `chunk failed {i, range, err}` (on hard failure)
- `backfill complete {chunks, downloaded, upserted, retries, seconds}`

Set `LOG_LEVEL=debug` for the engine to also see `subscribed` acks and debug detail.

**Viewing logs (production):**
```bash
journalctl -u market-data-engine -f          # live engine logs
journalctl -u market-data-api --since "09:15" # API logs
journalctl -u market-data-engine --since today | grep '"level":"error"'
```

---

## 12. Build & deployment

### 12.1 Prerequisites

- A Linux server (Ubuntu) with **TimescaleDB** reachable (this project's DB is on `164.52.201.122`, colocated with the app).
- **Node.js ≥ 20** (installer provisions Node 22 via NodeSource if missing).
- Root SSH access to the server. Production app directory: `/home/vtrader/market-data`.

### 12.2 First-time deployment

**Step 1 — ship code from your workstation to the server** (creates the directory; excludes `node_modules`, which the server installs itself):
```bash
rsync -av --delete --exclude node_modules --exclude .git \
  ~/Claude/Projects/market-data/ root@164.52.201.122:/home/vtrader/market-data/
```

**Step 2 — one-command install on the server:**
```bash
ssh root@164.52.201.122
cd /home/vtrader/market-data
cp .env.example .env          # set PG*/WS_* values (quote the password!)
cp fyers.json.example fyers.json   # set access_token + apiKey (for backfill)
bash deploy/install.sh
```

`deploy/install.sh` (idempotent) does:
1. Install Node 22 if missing/old.
2. Create the `vtrader` system user if absent.
3. Verify `.env` exists.
4. `rm -rf node_modules` then `npm install --omit=dev` **as root** (avoids service-user cache permission issues).
5. `npm run migrate` — creates the DB (if the role has `CREATEDB`) and applies `sql/001_schema.sql` + `sql/002_functions.sql`.
6. `chown -R vtrader` the whole app directory.
7. Render and install the systemd units, then `enable` + `start` `market-data-engine` and `market-data-api`, and enable the EOD timer.

**Step 3 — verify:**
```bash
systemctl status market-data-engine market-data-api
curl localhost:8080/health
journalctl -u market-data-engine -f
```

### 12.3 systemd units

- `market-data-engine.service` — runs `node src/index.js` as `vtrader`, `Restart=always`, `RestartSec=3`, `StartLimitIntervalSec=0` (never gives up), starts on boot.
- `market-data-api.service` — runs `node src/api.js`, same restart policy.
- `market-data-eod.service` + `.timer` — optional end-of-day job at **15:45 IST Mon–Fri** (`Persistent=true`). Not required for candle building; enable only if you want the finalize/verify pass.

### 12.4 Deploying updated code

```bash
# 1. from workstation
rsync -av --delete --exclude node_modules --exclude .git \
  ~/Claude/Projects/market-data/ root@164.52.201.122:/home/vtrader/market-data/
# 2. on server (idempotent: reinstalls deps, re-applies schema, restarts services)
cd /home/vtrader/market-data && bash deploy/install.sh
```
For a code-only change (no new deps or schema) you can instead just:
```bash
systemctl restart market-data-engine market-data-api
```

### 12.5 Docker alternative

`docker-compose.yml` provides `migrate` + `engine` + `api` with `restart: always`:
```bash
cd /home/vtrader/market-data
docker compose up -d --build
docker compose logs -f engine
```
Use **either** systemd **or** Docker, not both.

---

## 13. Running the system

### 13.1 Live ingestion service
```bash
# production (managed by systemd)
systemctl start|stop|restart market-data-engine
# foreground (debugging)
cd /home/vtrader/market-data && node src/index.js
```

### 13.2 Candle API
```bash
systemctl start|stop|restart market-data-api
# manual
node src/api.js
```
Endpoints:
```
GET /health
GET /symbols?underlying=NIFTY&type=OPTION
GET /candles?symbol=<symbol>&tf=<tf>&from=<ISO>&to=<ISO>&limit=<n>
```
`tf` accepts `1m,3m,5m,15m,30m,1h,4h,daily` and arbitrary values (`2m`, `45m`, `2h`).

### 13.3 Historical backfill
```bash
cd /home/vtrader/market-data

# preview conversion + chunk plan (no calls)
node scripts/fyers_backfill.js --symbol NIFTY_28JUL26_PE_24500 \
  --from 2023-01-01 --to 2025-07-11 --resolution 1 --dry-run

# real import into candles_1m
node scripts/fyers_backfill.js --symbol NIFTY_28JUL26_PE_24500 \
  --from 2023-01-01 --to 2025-07-11 --resolution 1

# many symbols in sequence (shares the throttle)
for S in NIFTY SENSEX NIFTY_28JUL26_PE_24500 SENSEX_16JUL26_PE_78600; do
  node scripts/fyers_backfill.js --symbol "$S" --from 2026-07-10 --to 2026-07-10 --resolution 1
done
```

---

## 14. Verification

### 14.1 Live is working (during market hours)
- `journalctl -u market-data-engine -f` shows `ws connected` then `engine stat` with a rising `written`.
- Rows accumulate:
  ```sql
  SELECT count(*) FROM ticks;
  SELECT count(*) FROM candles_1m WHERE bucket_start >= date_trunc('day', now());
  ```
- API returns a forming candle (`final:false`) for the current minute:
  ```bash
  curl "http://localhost:8080/candles?symbol=INDEX_NIFTY&tf=1m&limit=3"
  ```

### 14.2 Feed sanity (any time)
```bash
node scripts/probe.js     # prints raw ticks + KEEP/DROP session decision (15s)
```

### 14.3 Historical import is working
```sql
SELECT i.symbol, count(*) AS candles, min(bucket_start), max(bucket_start)
FROM candles_1m c JOIN instruments i USING (instrument_id)
WHERE bucket_start >= '2026-07-10' AND bucket_start < '2026-07-11'
GROUP BY 1 ORDER BY 1;
```
A full NSE/BSE session is **375** one-minute candles (09:15–15:29). Fewer with a later `min(bucket_start)` means the contract simply had no early trades (legitimate).

### 14.4 Timeframe rollups are correct
```bash
node scripts/seedTest.js   # seeds known ticks, compares DB 1m & 5m vs a reference -> PASS/FAIL
```
And live via the API:
```bash
curl "http://localhost:8080/candles?symbol=NIFTY_28JUL26_PE_24500&tf=15m&from=2026-07-10T00:00:00Z&to=2026-07-11T00:00:00Z"
```

---

## 15. Troubleshooting guide

| Symptom | Likely cause | Fix |
|---|---|---|
| `password authentication failed` at migrate/start | `#`/`@` in `PGPASSWORD` truncated by dotenv | Quote it: `PGPASSWORD="Vtrader@#2026"` |
| Engine connects but `written:0`, tables empty | Market closed, or all ticks out-of-session | Expected off-hours. Verify with `scripts/probe.js`; during 09:15–15:30 it should flow |
| `instruments` and `ticks` both 0 during market hours | Engine not running, or WS not delivering | Check `systemctl status market-data-engine`; run `scripts/probe.js` to confirm the feed |
| `npm install` EACCES on `/home/vtrader/.npm` | npm cache owned by root | Reinstaller installs as root then chowns; or `rm -rf /home/vtrader/.npm` and re-run `install.sh` |
| `Unknown key 'StartLimitIntervalSec' in [Service]` | Key in wrong section (older unit) | Fixed in templates ([Unit]); re-run `install.sh` |
| Backfill `no_data` for an option | Weekly/monthly guess wrong, or contract didn't trade | Re-run with `--fy-symbol NSE:...`; confirm the contract existed on those dates |
| Backfill fails with auth error | Expired/invalid `access_token` | Update `fyers.json` `access_token`; auth errors are not retried by design |
| Backfill stops mid-run (429/5xx/network) | Transient API/network failure | Just re-run the same command — it resumes from the DB high-water mark |
| Duplicate rows feared after re-import | — | Impossible: unique `(instrument_id, bucket_start)` + UPSERT. Safe to re-run |
| Missing early-session candles for an illiquid option | No trades in those minutes | Expected — real gaps, not an error |
| Stray candle after 15:30 (e.g. 17:17) | Leftover test tick / off-hours tick stored with filter off | Delete it; ensure `DROP_TICKS_OUTSIDE_SESSION=true` |
| API returns `count:0` | No data for that symbol/range, or wrong symbol (indices are `INDEX_NIFTY`) | Check symbol casing and range; confirm rows exist in `candles_1m` |
| Can't see the database in a GUI | Connected to wrong host/db | `\conninfo`; connect to host `164.52.201.122`, db `vtrader` |
| Timezone confusion in bucket times | Stored in UTC; IST = +05:30 | 09:15 IST = 03:45 UTC. Session anchoring uses the 09:15 origin |

**General recovery procedure:** because ticks are the durable log and candles are a deterministic projection, recovery is automatic — restart the engine and it rebuilds the current session from ticks. For historical, re-run the backfill; it resumes and de-duplicates by construction.

---

## 16. Validation & testing checklist

Post-deployment, confirm each item:

- [ ] `curl localhost:8080/health` returns `{ok:true}`.
- [ ] `systemctl is-enabled market-data-engine market-data-api` → both `enabled` (start on boot).
- [ ] `systemctl status ...` → both `active (running)`.
- [ ] `psql \dt` shows `instruments`, `ticks`, `candles_1m`.
- [ ] `SELECT * FROM get_candles('INDEX_NIFTY','5 minutes');` executes without error.
- [ ] `node scripts/seedTest.js` prints `ALL PASS`, then cleanup SQL is run.
- [ ] `node scripts/probe.js` connects and prints `subscribed ->` for all channels.
- [ ] During market hours: `written` rises; `ticks` and `candles_1m` grow.
- [ ] Backfill `--dry-run` for a known option prints the expected Fyers symbol.
- [ ] Backfill one day for one symbol → ~375 candles (liquid) in `candles_1m`.
- [ ] Re-run the same backfill → `upserted` count reflects no new duplicates.
- [ ] API rollups: 1m/5m/15m/1h return correct first/last OHLC, session-anchored.
- [ ] Restart the engine mid-session → `session recovery complete` rebuilds candles; no gaps/dupes.
- [ ] `.env` has `DROP_TICKS_OUTSIDE_SESSION=true` and a quoted password.
- [ ] Test data (e.g. `INDEX_SYNTH`, stray 17:17 candle) removed before go-live.

---

## 17. Appendices

### 17.1 Environment variables — quick reference
See §4.1. Engine/API/migrate/EOD read `.env`; backfill reads `.env` (DB) + `fyers.json` (Fyers).

### 17.2 API endpoints — quick reference
```
GET /health                                   -> {ok, ts}
GET /symbols?underlying=&type=                -> {count, symbols[]}
GET /candles?symbol=&tf=&from=&to=&limit=     -> {symbol, tf, count, candles[{t,o,h,l,c,v,oi,n,final}]}
GET /data/candle?symbol=&from=&to=&frequency= -> {candles[{time,open,high,low,close,volume,oi,n,final}]}  (legacy-compatible)

Manual data-fill service (UI/Postman):
POST /fill  {from,to,symbol,resolution?,overwrite?,onlyMissing?,options?,expiry?,band?} -> {jobId,poll}
GET  /fill/jobs?limit=       -> recent runs (history)
GET  /fill/:id               -> job status + summary + counts
GET  /fill/:id/symbols?status=invalid -> per-symbol log
GET  /fill/:id/report        -> counts + problem symbols (invalid/no_data/error + reason)
  symbol: index (NIFTY) | contract (SENSEX_16JUL26_PE_76200) | equity (TCS-EQ).
  options:true on an index enumerates ATM±band across expiry (all-remaining|current-month|DDMONYY).
  Auth: header x-api-key required if FILL_API_KEY is set. Logged in fill_jobs/fill_symbol_log + logs/fill-<id>.log.
```

**Legacy compatibility (`/data/candle`).** Matches the old vtrader candle API so
existing algos work unchanged:
- Params: `symbol` (bare index names like `NIFTY` map to `INDEX_NIFTY`), `from`/`to`
  as `yyyy-mm-dd` (`to` inclusive), `frequency` (Fyers-style: `15`, `60`, `D`,
  **`1W`** weekly, **`1M`** monthly). `userId` / `brokerName` are accepted and ignored.
  Note `1M` (capital) is monthly; `1`/minutes are minute bars.
- **Weekly / monthly** are rolled up on demand from the daily table (weeks start
  Monday, months on the 1st) — for indices, options, and stocks alike.
- Response: `{ "candles": [ { time (epoch seconds), open, high, low, close, volume, oi } ] }`
  — identical keys/format to the old API, with `oi` added.
- Bare index names are also accepted on `/candles`. Timestamps already align:
  our session-anchored `bucket_start` equals the old API's `time` epoch.

### 17.3 npm scripts
```
npm run engine     # node src/index.js   (live ingest + projection)
npm run api        # node src/api.js      (candle API)
npm run migrate    # node src/migrate.js  (create DB + schema)
npm run backfill         # node scripts/fyers_backfill.js  (one symbol)
npm run backfill-options # node scripts/backfill_options.js (option chain, ATM band)
npm run enrich-oi        # node scripts/enrich_oi.js  (EOD OI enrichment)
npm run rollup           # node scripts/rollup.js  (populate materialized rollup tables)
npm run backfill-stocks  # node scripts/backfill_stocks.js (equity 15m from MySQL list)
npm run rollup-stocks    # node scripts/rollup_stocks.js (stock rollups from 15m base)
npm test           # node test/aggregator.test.js
```

### 17.4 Resolution → table map
See §7.3. `1` → `candles_1m` (canonical); others → `candles_<tf>` (auto-created on first import).

### 17.5 Key invariants
- Ticks are the source of truth; candles are a deterministic, idempotent projection.
- Only 1-minute candles are materialized by the live path; all other timeframes are derived on demand.
- Every candle table is keyed on `(instrument_id, bucket_start)`; all writes are UPSERTs.
- Higher-timeframe buckets are anchored to 09:15 IST.
- Nothing in the pipeline branches on a specific symbol.

