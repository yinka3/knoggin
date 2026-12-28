#!/usr/bin/env bash
# Grade a finished run with MEME's judge.py (gpt-4o via OpenRouter) and score it.
#   judge.sh <run name> <dataset json> [passes, default "single agent"]
set -euo pipefail
NAME="$1"; DATA="$2"; PASSES="${3:-single agent}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${KNOGGIN_REPO:-$(cd "$HERE/../.." && pwd)}"
# MEME's public repo (for judge.py), kept outside this checkout.
MEME="${MEME_REPO:-${MEME_DATA:-$HOME/meme-data}/MEME-public}"
OUT="$HERE/runs/$NAME"
if [ -z "${OPENROUTER_API_KEY:-}" ]; then
  OPENROUTER_API_KEY=$(grep '^OPENROUTER_API_KEY=' "$REPO/.env" | cut -d= -f2- | tr -d '\r"')
fi
# judge.py makes a plain OpenAI client; these point it at OpenRouter.
export OPENAI_API_KEY="$OPENROUTER_API_KEY" OPENAI_BASE_URL="https://openrouter.ai/api/v1"
# judge.py needs the openai package, which the Knoggin venv has.
PY="${JUDGE_PYTHON:-${UV_PROJECT_ENVIRONMENT:-$REPO/server/.venv}/bin/python}"
for pass in $PASSES; do
  python3 -I "$HERE/to_judge.py" --data "$DATA" --runs "$OUT"/w* --pass "$pass" \
    --out "$OUT/agent_outputs/$pass"
  "$PY" -I "$MEME/code/eval/judge.py" -d "$OUT/agent_outputs/$pass" \
    -o "$OUT/eval_results/$pass" --judge-model openai/gpt-4o -w 4 \
    2>&1 | tee "$OUT/logs/judge-$pass.log"
  echo "== $pass"
  python3 -I "$HERE/score.py" "$OUT/eval_results/$pass" | tee "$OUT/score-$pass.md"
done
