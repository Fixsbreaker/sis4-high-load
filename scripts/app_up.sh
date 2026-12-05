#!/usr/bin/env bash
# Starts PostgreSQL, Redis and Kafka for the service. It uses its own empty database,
# polls_app, with the final schema, so the benchmark databases are never touched.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile app up -d --wait primary redis kafka
psql_in() { docker compose exec -T primary psql -U postgres -v ON_ERROR_STOP=1 -q "$@"; }
if [ "$(psql_in -At -c "SELECT count(*) FROM pg_database WHERE datname = 'polls_app'")" = 0 ]; then
  psql_in -c 'CREATE DATABASE polls_app'
  for migration in 000_tables 001_baseline 002_indexes 003_partitioning; do
    psql_in -d polls_app -f "/db/migrations/$migration.sql" >/dev/null
  done
fi
echo "ready: PostgreSQL 127.0.0.1:55432/polls_app, Redis 127.0.0.1:56379, Kafka 127.0.0.1:59092"
