#!/usr/bin/env bash
# Run MEME scenarios across N workers, each with its own database and folder.
#   run_all.sh <run name> <workers> <dataset json> [scenario IDs, comma-separated]
# With no IDs, all scenarios in the dataset are split round-robin.
# Rerunning the same command resumes: finished scenarios are skipped.
# Extra run.py flags go in MEME_RUN_ARGS, e.g. MEME_RUN_ARGS="--budget-usd 15".
set -euo pipefail
NAME="$1"; WORKERS="$2"; DATA="$3"; IDS="${4:-}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="$HERE/runs/$NAME"
mkdir -p "$OUT/logs"
if [ -z "$IDS" ]; then
  IDS=$(python3 -I -c 'import json,sys; print(",".join(str(e["episode_id"]) for e in json.load(open(sys.argv[1]))))' "$DATA")
fi
IFS=, read -ra ALL <<< "$IDS"
DBS=()
for w in $(seq 1 "$WORKERS"); do DBS+=("meme_${NAME//-/_}_w$w"); done
bash "$HERE/pg_up.sh" "${DBS[@]}" >/dev/null
pids=()
for w in $(seq 1 "$WORKERS"); do
  mine=()
  for i in "${!ALL[@]}"; do
    if [ $(( i % WORKERS )) -eq $(( w - 1 )) ]; then mine+=("${ALL[$i]}"); fi
  done
  [ ${#mine[@]} -eq 0 ] && continue
  list=$(IFS=,; echo "${mine[*]}")
  echo "worker $w: ${#mine[@]} scenarios"
  bash "$HERE/run_worker.sh" "${DBS[$((w-1))]}" --data "$DATA" --out "$OUT/w$w" \
    --episodes "$list" ${MEME_RUN_ARGS:-} > "$OUT/logs/w$w.log" 2>&1 &
  pids+=($!)
done
status=0
for pid in "${pids[@]}"; do wait "$pid" || status=1; done
echo "all workers finished (status $status)"
exit $status
