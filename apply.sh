#!/usr/bin/env bash
# Apply the schema with psql (alternative to `npm run migrate`).
# Usage: ./apply.sh
set -euo pipefail

HOST="${PGHOST:-164.52.201.122}"
PORT="${PGPORT:-5432}"
DB="${PGDATABASE:-vtrader}"
USER="${PGUSER:-vtrader}"
export PGPASSWORD="${PGPASSWORD:-Vtrader@#2026}"

echo ">> ensuring database '$DB' exists"
psql -h "$HOST" -p "$PORT" -U "$USER" -d postgres -tc \
  "SELECT 1 FROM pg_database WHERE datname='$DB'" | grep -q 1 || \
  psql -h "$HOST" -p "$PORT" -U "$USER" -d postgres -c "CREATE DATABASE \"$DB\""

echo ">> applying sql/001_schema.sql"
psql -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -v ON_ERROR_STOP=1 -f sql/001_schema.sql

echo ">> applying sql/002_functions.sql"
psql -h "$HOST" -p "$PORT" -U "$USER" -d "$DB" -v ON_ERROR_STOP=1 -f sql/002_functions.sql

echo ">> done"
