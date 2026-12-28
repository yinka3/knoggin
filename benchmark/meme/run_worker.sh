#!/usr/bin/env bash
# Run one MEME worker: run_worker.sh <database> <run.py args...>
#
# Paths and settings come from the environment (defaults are the dev box):
#   KNOGGIN_REPO   the Knoggin checkout (default: this one)   UV_PROJECT_ENVIRONMENT  its venv
#   MEME_PG_URL    Postgres URL without a database name
#   EMBEDDING_MODEL / RERANKER_MODEL / PREFER_GPU / RESOURCE_PROFILE  as in .env
# OPENROUTER_API_KEY is read from the environment or the repo's .env.
set -euo pipefail
DB="$1"; shift
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${KNOGGIN_REPO:-$(cd "$HERE/../.." && pwd)}"
UV="${UV:-$(command -v uv || echo "$HOME/.local/bin/uv")}"
cd "$REPO/server"
if [ -z "${OPENROUTER_API_KEY:-}" ]; then
  OPENROUTER_API_KEY=$(grep '^OPENROUTER_API_KEY=' "$REPO/.env" | cut -d= -f2- | tr -d '\r"')
fi
export OPENROUTER_API_KEY
export DATABASE_URL="${MEME_PG_URL:-postgresql://knoggin:knoggin@127.0.0.1:55440}/$DB"
export PYTHONPATH="$REPO/server/src:$HERE"
export KNOGGIN_REPO="$REPO"
export HF_HUB_OFFLINE="${HF_HUB_OFFLINE:-1}"
exec "$UV" run --frozen python "$HERE/run.py" "$@"
