#!/usr/bin/env bash
# Start the MEME benchmark Postgres (kept between runs) and its worker databases.
set -euo pipefail
NAME=knoggin-meme-pg
if ! docker inspect "$NAME" >/dev/null 2>&1; then
  docker run -d --name "$NAME" --restart unless-stopped \
    -e POSTGRES_USER=knoggin -e POSTGRES_PASSWORD=knoggin -e POSTGRES_DB=postgres \
    -v knoggin-meme-pg:/var/lib/postgresql/data -p 127.0.0.1:55440:5432 \
    pgvector/pgvector:0.8.0-pg16-trixie@sha256:4f26f01433671ee540195bff27f4890acca58cb49cf6d61ea12008d842ec0699 \
    -c max_connections=300
else
  docker start "$NAME" >/dev/null
fi
for _ in $(seq 30); do
  docker exec "$NAME" pg_isready -U knoggin -q && break
  sleep 1
done
for db in "$@"; do
  exists=$(docker exec "$NAME" psql -U knoggin -d postgres -Atc "SELECT 1 FROM pg_database WHERE datname='$db'")
  [ "$exists" = 1 ] || docker exec "$NAME" psql -U knoggin -d postgres -qc "CREATE DATABASE $db"
done
docker exec "$NAME" psql -U knoggin -d postgres -Atc "SELECT datname FROM pg_database WHERE datname LIKE 'meme_%' ORDER BY 1"
