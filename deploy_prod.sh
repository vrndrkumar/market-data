#!/usr/bin/env bash
# =============================================================================
# Incremental production deploy — RUN THIS ON YOUR LOCAL MAC.
# Syncs code to the server, installs deps, runs the DB migration, restarts the
# live services, and verifies them. Idempotent — this is the everyday update
# command. It does NOT import data (that's a manual, one-off task).
#
#   ./deploy_prod.sh
#   SERVER=root@1.2.3.4 APP_DIR=/home/vtrader/market-data ./deploy_prod.sh
#
# Server credentials (.env, fyers.json) are NEVER overwritten.
# =============================================================================
set -euo pipefail

SERVER="${SERVER:-root@164.52.201.122}"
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

# --- 2. Install deps + migrate + restart services (idempotent installer) -----
echo
echo "==> [2/3] Installing deps, running migration, restarting services"
ssh "$SERVER" "cd '$APP_DIR' && bash deploy/install.sh"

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
echo " DONE. Code synced, migration applied, services restarted."
echo " Logs:  ssh $SERVER 'journalctl -u market-data-engine -f'"
echo "==================================================================="
