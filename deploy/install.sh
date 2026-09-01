#!/usr/bin/env bash
# One-command production install for market-data.
# Idempotent: safe to re-run for upgrades. Run as root on the server:
#   cd /home/vtrader/market-data && bash deploy/install.sh
set -euo pipefail

APP_DIR="${APP_DIR:-/home/vtrader/market-data}"
SVC_USER="${SVC_USER:-vtrader}"

echo ">> app dir : $APP_DIR"
echo ">> run as  : $SVC_USER"
cd "$APP_DIR"

# 1) Node.js 20+ (install v22 from NodeSource if missing/old)
need_node=1
if command -v node >/dev/null 2>&1; then
  major="$(node -v | sed 's/v//' | cut -d. -f1)"
  [ "$major" -ge 20 ] && need_node=0
fi
if [ "$need_node" -eq 1 ]; then
  echo ">> installing Node.js 22"
  curl -fsSL https://deb.nodesource.com/setup_22.x | bash -
  apt-get install -y nodejs
fi
NODE_BIN="$(command -v node)"
echo ">> node: $NODE_BIN ($(node -v))"

# 2) service user
if ! id -u "$SVC_USER" >/dev/null 2>&1; then
  echo ">> creating system user $SVC_USER"
  useradd -r -m -s /usr/sbin/nologin "$SVC_USER"
fi

# 3) .env must exist with real credentials
if [ ! -f "$APP_DIR/.env" ]; then
  echo "!! $APP_DIR/.env is missing."
  echo "   cp .env.example .env  and set PG* / WS_* values, then re-run."
  exit 1
fi

# 4) install production deps AS ROOT (avoids service-user cache permission
#    issues), starting from a clean node_modules to clear any partial install.
echo ">> npm install"
rm -rf "$APP_DIR/node_modules"
( cd "$APP_DIR" && npm install --omit=dev --no-audit --no-fund )

# 5) create DB + schema (idempotent)
#    Skip with SKIP_MIGRATE=1 when the schema already exists and the connecting
#    user isn't the table owner (re-running DDL would fail "must be owner of
#    table ..."). The app only needs DML rights, not ownership, so skipping is
#    safe once the schema is in place.
if [ "${SKIP_MIGRATE:-0}" = "1" ]; then
  echo ">> SKIP_MIGRATE=1 -> skipping schema migration"
else
  echo ">> applying schema (npm run migrate)"
  ( cd "$APP_DIR" && npm run migrate )
fi

# 6) hand the whole app (incl. node_modules) to the service user
chown -R "$SVC_USER":"$SVC_USER" "$APP_DIR"

# 7) install + (re)start systemd services
echo ">> installing systemd units"
for svc in engine api confirm chain eod eod-backfill stocks-eod; do
  sed "s#__NODE__#$NODE_BIN#g; s#__DIR__#$APP_DIR#g; s#__USER__#$SVC_USER#g" \
    "deploy/market-data-$svc.service.tmpl" > "/etc/systemd/system/market-data-$svc.service"
done
# Timers (no placeholders): tick finalize (15:45), index/option Fyers backfill
# (16:00), stock EOD backfill/rollup (16:30).
cp deploy/market-data-eod.timer          /etc/systemd/system/market-data-eod.timer
cp deploy/market-data-eod-backfill.timer /etc/systemd/system/market-data-eod-backfill.timer
cp deploy/market-data-stocks-eod.timer   /etc/systemd/system/market-data-stocks-eod.timer

systemctl daemon-reload
systemctl enable market-data-engine market-data-api market-data-confirm market-data-chain
systemctl restart market-data-engine market-data-api market-data-confirm market-data-chain
systemctl enable --now market-data-eod.timer market-data-eod-backfill.timer market-data-stocks-eod.timer

sleep 2
echo
systemctl --no-pager --lines=0 status market-data-engine market-data-api market-data-confirm market-data-chain || true
systemctl --no-pager list-timers 'market-data-*.timer' || true
echo
echo ">> done. Services auto-restart on crash and start on boot."
echo "   live logs : journalctl -u market-data-engine -f"
echo "   api check : curl localhost:8080/health"
echo "   eod job   : journalctl -u market-data-eod  (runs 15:45 IST Mon-Fri)"
