#!/bin/bash
# Runs once on first start of an empty data volume. One database and one least-privilege owner per service (ADR-006).
# Passwords come from environment variables; nothing is hardcoded.
set -euo pipefail

create_db() {
  local db="$1" user="$2" pass="$3"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
    -v db="$db" -v usr="$user" -v pwd="$pass" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'usr', :'pwd')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'usr') \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'db', :'usr')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'db') \gexec
SQL
}

create_db producer_db     producer_app     "$PRODUCER_DB_PASSWORD"
create_db consumer_db     consumer_app     "$CONSUMER_DB_PASSWORD"
create_db recovery_db     recovery_app     "$RECOVERY_DB_PASSWORD"
create_db tracking_db     tracking_app     "$TRACKING_DB_PASSWORD"
create_db notification_db notification_app "$NOTIFICATION_DB_PASSWORD"
