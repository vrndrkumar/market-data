#!/usr/bin/env bash
# =============================================================================
# Incremental production deploy — RUN THIS ON YOUR LOCAL MAC.
# Syncs code to the server, installs deps, restarts the live services, and
# verifies them. Idempotent — this is the everyday update command. It does NOT
# import data (that's a manual, one-off task).
#
# The DB schema is already in place in prod and rarely changes, so the migration
# step is SKIPPED BY DEFAULT (re-running the schema DDL fails when the connecting
# user isn't the table owner, which would abort the deploy before the restart).
# When you actually add a migration, run it explicitly with RUN_MIGRATE=1.
#
#   ./deploy_prod.sh                       # normal deploy (no migration)
#   RUN_MIGRATE=1 ./deploy_prod.sh         # also apply schema migrations
#   SERVER=root@1.2.3.4 APP_DIR=/home/vtrader/market-data ./deploy_prod.sh
#
# Server credentials (.env, fyers.json) are NEVER overwritten.
# =============================================================================
set -euo pipefail

SERVER="${SERVER:-root@200.141.15.69}"
APP_DIR="${APP_DIR:-/home/vtrader/market-data}"
LOCAL_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "==================================================================="
echo " Deploy target : $SERVER:$APP_DIR"
echo "==================================================================="

# --- 1. Sync code (preserve server secrets + node_modules) -------------------
echo
echo "==> [1/3] Syncing code to server (keeping server .env / fyers.json)"
rsync -av --delete \
  --exclude node_modules --exclude .git \
  --exclude .env --exclude fyers.json \
  "$LOCAL_DIR"/ "$SERVER:$APP_DIR/"

# --- 2. Install deps + (optional migrate) + restart services -----------------
# Migration is skipped unless RUN_MIGRATE=1. Default -> SKIP_MIGRATE=1.
SKIP_MIGRATE="${SKIP_MIGRATE:-1}"
[ "${RUN_MIGRATE:-0}" = "1" ] && SKIP_MIGRATE=0
echo
if [ "$SKIP_MIGRATE" = "1" ]; then
  echo "==> [2/3] Installing deps, restarting services (migration skipped)"
else
  echo "==> [2/3] Installing deps, running migration, restarting services"
fi
ssh "$SERVER" "cd '$APP_DIR' && SKIP_MIGRATE='$SKIP_MIGRATE' bash deploy/install.sh"

# --- 3. Verify services + API health -----------------------------------------
echo
echo "==> [3/3] Verifying services and API health"
ssh "$SERVER" '
  set -e
  systemctl is-active market-data-engine market-data-api
  echo -n "health: "; curl -fsS localhost:8080/health; echo
'

echo
echo "==================================================================="
echo " DONE. Code synced, services restarted$([ "$SKIP_MIGRATE" = "1" ] && echo " (migration skipped)" || echo ", migration applied")."
echo " Logs:  ssh $SERVER 'journalctl -u market-data-engine -f'"
echo "==================================================================="
