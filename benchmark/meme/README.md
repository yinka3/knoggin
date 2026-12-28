# MEME harness for Knoggin

Runs MEME's filler32k scenarios through Knoggin and answers every checkpoint
two ways, from the same memory:

- **single**: one read of memory (Project Context, plus one Episode search with
  the found Episodes' source messages; raw message search if no Episode
  matches), given to MEME's own answer prompt at temperature 0, 500 tokens.
  This is the paper's protocol, comparable to its main table.
- **agent**: the full Knoggin agent, asked the question as written in a new
  session that is deleted afterward. Report it separately; it is not
  comparable to the paper's single-read systems.

Every Knoggin role and both answer passes use `anthropic/claude-haiku-5.5`.
Grading is MEME's `judge.py` with `openai/gpt-4o` through OpenRouter. The run
config is written by `run.py` (`_config`) to each worker's `config/knoggin.yml`
and recorded in its `manifest.json`.

## Files

- `run.py`: one worker. Builds memory for each scenario, answers, writes
  `answers_single.jsonl`, `answers_agent.jsonl`, `retrievals.jsonl` (the exact
  memory each single-read answer got), `traces_agent.jsonl`, `snapshots/`,
  `episodes.jsonl` (finished scenarios, with time and spend) and `errors.jsonl`.
- `meme_dataset.py`: turns a scenario into timed sessions and checkpoints.
- `run_worker.sh`, `run_all.sh`: launch one or N workers (N databases).
- `pg_up.sh`: starts the benchmark Postgres (`knoggin-meme-pg`, port 55440).
- `to_judge.py`, `judge.sh`: write judge input files, grade, score.
- `score.py`: the paper's scoring (ER/Agg/Tr pass rate; Del/Cas/Abs real
  passes; overall is the mean of the six). Reproduces November's 0.31 from
  its archived grades.
- `domain.json`: the project domain November used.

## Setup

1. This checkout at the commit you want to measure, with its venv synced
   (`cd server && uv sync --frozen`), rootless Docker running, and
   `OPENROUTER_API_KEY` in the environment or the repo's `.env`.
2. Get the dataset (v1.1, which drops 10 mislabeled Absence questions) and
   MEME's judge, outside the checkout:

   ```bash
   export MEME_DATA=~/meme-data
   mkdir -p $MEME_DATA/hf-v1.1 && cd $MEME_DATA
   curl -L -o hf-v1.1/meme_filler32k.json \
     https://huggingface.co/datasets/meme-benchmark/MEME/resolve/7d02962893/meme_filler32k.json
   sha256sum hf-v1.1/meme_filler32k.json   # b3c910f4a00848fa4a4dba5b088208114627dc5a94c457c2888fd98b6b5087a8
   git clone --depth 1 https://github.com/SeokwonJung-Jay/MEME-public
   ```

3. Machine settings, if not the defaults:

   ```bash
   export UV_PROJECT_ENVIRONMENT=...        # the Knoggin venv (default: server/.venv)
   # Embedding and reranker: leave EMBEDDING_MODEL and RERANKER_MODEL unset for
   # the defaults (bge-base-en-v1.5, bge-reranker-base), as the smoke test used.
   # Whatever you use, write it down with the results.
   export PREFER_GPU=true
   export HF_HUB_OFFLINE=0                  # first run only, to download models
   ```

## Running

From `benchmark/meme`; results go to `runs/` (not committed).

```bash
DATA=$MEME_DATA/hf-v1.1/meme_filler32k.json
# Smoke test: one scenario, about 10 minutes and $0.11.
bash run_all.sh smoke 1 $DATA pl_001
bash judge.sh smoke $DATA

# Full run, 5 workers. Rerun the same command to resume after a stop.
bash run_all.sh full 5 $DATA
bash judge.sh full $DATA
```

One worker needs about 5 GB of RAM on CPU. Watch `runs/<name>/logs/w*.log`,
and `runs/<name>/w*/episodes.jsonl` for finished scenarios.

To compare with November on the same questions:
`python3 score.py <Nov eval_results dirs> --drop-v11 <v1.0 json> <v1.1 json>`
(November is still 0.31 on v1.1's questions).

## Smoke test, 2026-12-28 (dev box, CPU, pl_001)

580 s per scenario (build 305 s, answering 275 s), 24 windows, $0.11 of
Knoggin spend. Both passes passed ER, Tr and Del and failed Cas, Abs and Agg.
Cascade failed because Context still had the old medication after the change
that should have cascaded to it.
