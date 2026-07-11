# market-data — real-time candle engine

A symbol-agnostic OHLCV candle engine for NSE/BSE indices and full option chains,
built on **TimescaleDB** + **Node.js**. Serves candles for **any timeframe**, both
**live** (market hours) and **off-market**, with crash-safe recovery.

Supports out of the box: NIFTY, BANKNIFTY, SENSEX and **every** CE/PE contract on
their option chains — automatically, with zero symbol-specific code. Any new
strike or expiry registers itself on first tick.

---

## Core design

**Ticks are the durable log; candles are a deterministic projection of them.**
This one principle gives exactly-once behaviour almost for free:

- Every accepted tick is appended to a `ticks` hypertable. A unique index
  `(instrument_id, ts, ltp, cum_volume)` + `ON CONFLICT DO NOTHING` collapses
  duplicate snapshots **and** any post-crash replay to a single row.
- `candles_1m` is computed from ticks by a pure SQL function and written with
  `UPSERT` keyed on `(instrument_id, bucket_start)`. Recomputing a bucket always
  yields the identical row, so re-processing is safe — no duplicate or corrupt
  candles are possible.
- **Recovery** = re-run that projection over the current session from the tick
  log. On every boot the engine rebuilds today's candles before accepting live
  traffic. At-least-once + idempotent upsert = effectively exactly-once.

**Only 1-minute candles are materialised.** Every higher/other timeframe
(3m, 5m, 15m, 30m, 1h, 4h, daily, or arbitrary like 2m/45m) is rolled up from
1m **on demand** via `get_candles(...)`, session-anchored to **09:15 IST**.
Rolling up ~375 rows/instrument/day is cheap and avoids scanning raw ticks per
request.

```
 index WS  ─┐
            ├─▶ normalize + dedup ─▶ ticks (hypertable, source of truth)
 option WS ─┘                              │
                                           ▼   (deterministic SQL projection)
                                      candles_1m (hypertable, materialised)
                                           │
                                           ▼   get_candles(symbol, tf, ...)
                                   any timeframe, live + historical  ─▶  API
```

---

## Fault tolerance

| Failure | Behaviour |
|---|---|
| App crash / Docker restart / reboot | On boot, recompute current session from ticks. No manual step. |
| WebSocket disconnect | Auto-reconnect w/ backoff + resubscribe; heartbeat watchdog forces reconnect on a stale socket; gap backfilled by dedup + replay. |
| Duplicate ticks (snapshot repeats) | Rejected by the unique tick index. |
| Duplicate candle generation | Impossible — candles are an idempotent UPSERT of a pure function. |
| Interrupted mid-write | Tick batch is re-queued on failure; candle upserts are transactional. Nothing half-written. |
| Late / out-of-order ticks | Landed in the tick log; the trailing recompute (last 3 min) re-derives affected candles until the finalize grace passes. |
| No-trade minutes | No synthetic candle by default (gaps are real). Forward-fill can be added if a strategy needs one candle per minute. |

---

## Setup

1. **Install deps**
   ```bash
   npm install
   ```
2. **Configure** — copy and edit env:
   ```bash
   cp .env.example .env       # DB creds + WS URL are pre-filled for your box
   ```
3. **Create DB + schema** (either one):
   ```bash
   npm run migrate            # Node-based; auto-creates the vtrader DB if missing
   # or
   ./apply.sh                 # psql-based
   ```
4. **Run**
   ```bash
   npm run engine             # ingest ticks + build candles (long-lived)
   npm run api                # candle API on :8080 (separate process)
   ```
   or everything via containers (auto-restart + migrate on start):
   ```bash
   docker compose up -d --build
   ```

---

## API

```
GET /health
GET /symbols?underlying=NIFTY&type=OPTION
GET /candles?symbol=<symbol>&tf=<tf>&from=<ISO>&to=<ISO>&limit=<n>
```

`tf` accepts `1m,3m,5m,15m,30m,1h,4h,daily` and arbitrary values (`2m`, `45m`, `2h`).
Provide `from`/`to` (ISO 8601) for a range, or `limit` for the most recent N candles.

Examples:
```bash
# Last 200 five-minute candles for a PE option
curl "http://localhost:8080/candles?symbol=NIFTY_28JUL26_PE_24500&tf=5m&limit=200"

# 15-minute NIFTY index candles for a day
curl "http://localhost:8080/candles?symbol=INDEX_NIFTY&tf=15m&from=2026-07-10T03:45:00Z&to=2026-07-10T10:00:00Z"
```

Response:
```json
{ "symbol":"INDEX_NIFTY","tf":"15m","count":25,
  "candles":[{"t":"2026-07-10T03:45:00.000Z","o":24200,"h":24230,"l":24190,"c":24215,"v":0,"n":812,"final":true}] }
```
`final:false` marks the still-forming candle. Symbols: indices are `INDEX_NIFTY` /
`INDEX_BANKNIFTY` / `INDEX_SENSEX`; options use the feed's `symbol`
(e.g. `NIFTY_28JUL26_PE_24500`).

---

## Layout

```
sql/001_schema.sql      instruments, ticks + candles_1m hypertables, dedup, compression/retention
sql/002_functions.sql   resolve_instrument(), get_candles()  (session-anchored rollup)
src/index.js            engine: ingest → dedup → project → recover
src/wsClient.js         resilient WebSocket (reconnect, heartbeat, resubscribe)
src/normalizer.js       symbol-agnostic parse, validation, session filter
src/instruments.js      auto-registering instrument registry + cache
src/writer.js           batched idempotent tick inserts
src/projector.js        deterministic ticks→candles_1m projection + recovery
src/api.js              Fastify candle API (any timeframe)
test/aggregator.test.js OHLCV / volume-delta / session / parsing tests
```

## Notes / knobs
- `TICK_FLUSH_MS` (1s) batches tick writes; `FORMING_FLUSH_MS` (2s) sets live-candle latency.
- Raw ticks: compressed after 1 day, dropped after 7 (candles_1m keep everything for backtests).
- IST is a fixed +05:30 offset (no DST). Regular session only (09:15–15:30); pre-open is dropped.
- Volume is the cumulative-delta of the feed's `volume` field, with a session-reset guard; indices carry no volume.
