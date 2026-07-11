# Monday production runbook

Server: `ssh root@164.52.201.122` · App dir: `/home/vtrader/market-data` (created in step 1)

TimescaleDB runs on this same box, so the app talks to it locally.

---

## First-time deploy (do this once, before 09:15)

### 1. Ship the code from your Mac → server
From your Mac, in the folder that contains `market-data/`:

```bash
rsync -av --delete \
  --exclude node_modules --exclude .git \
  ~/Claude/Projects/market-data/ \
  root@164.52.201.122:/home/vtrader/market-data/
```
This creates `/home/vtrader/market-data` and copies everything (including your
`.env`). `node_modules` is excluded — the server installs its own.

> On the server, `.env` can use `PGHOST=127.0.0.1` (DB is local). The IP also
> works. Keep `DROP_TICKS_OUTSIDE_SESSION=true` for production.

### 2. One command on the server
```bash
ssh root@164.52.201.122
cd /home/vtrader/market-data
bash deploy/install.sh
```
That single command: installs Node 22 if missing, installs deps, creates the DB
+ schema, then installs and starts two auto-restarting systemd services
(`market-data-engine`, `market-data-api`) and enables them on boot.

### 3. Confirm it's up
```bash
systemctl status market-data-engine market-data-api
curl localhost:8080/health
journalctl -u market-data-engine -f      # watch it live
```
Before the open you'll see `ws connected`. At 09:15 the `engine stat` log's
`written` count starts climbing and rows fill `ticks` → `candles_1m`.

---

## Auto-recovery — nothing to do

| Event | What happens |
|---|---|
| Engine/API crash | systemd restarts it in 3s (`Restart=always`, no give-up limit). |
| Server reboot | Both services start automatically (`enable` on boot). On start, the engine rebuilds the current session's candles from the tick log. |
| WebSocket drop | App reconnects with backoff + resubscribes; gap backfilled by dedup + replay. |
| Duplicate / late ticks | Deduped by unique index; late ticks re-projected within the grace window. |

No manual intervention, no data loss, no duplicate candles.

---

## Day-to-day

```bash
# health / data
curl "localhost:8080/candles?symbol=INDEX_NIFTY&tf=5m&limit=20"
curl "localhost:8080/symbols?underlying=NIFTY&type=OPTION"

# service control
systemctl restart market-data-engine        # e.g. after a config change
systemctl stop market-data-api
journalctl -u market-data-engine -f          # live logs
journalctl -u market-data-api --since "09:15" # today's API logs
```

## Deploying an update later
```bash
# from Mac
rsync -av --delete --exclude node_modules --exclude .git \
  ~/Claude/Projects/market-data/ root@164.52.201.122:/home/vtrader/market-data/
# on server
cd /home/vtrader/market-data && bash deploy/install.sh    # idempotent; restarts services
```

---

## Alternative: Docker (if you prefer containers)
`docker-compose.yml` is included. On a host with Docker:
```bash
cd /home/vtrader/market-data
docker compose up -d --build      # migrate + engine + api, all restart:always
docker compose logs -f engine
```
Use **either** systemd **or** Docker, not both.
