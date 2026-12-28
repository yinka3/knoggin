"""Write MEME judge.py input files from one or more worker run directories.

  python to_judge.py --data meme_filler32k.json --runs w1 w2 ... --pass single --out agent_outputs/single
"""

import argparse
import json
import sys
from pathlib import Path

PREFIX = {"personal_life": "pl", "software_project": "sw"}


def _rows(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--runs", type=Path, nargs="+", required=True)
    parser.add_argument("--pass", dest="pass_name", choices=("single", "agent"), required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--model", default="anthropic/claude-haiku-5.5")
    args = parser.parse_args()

    raw = {str(e["episode_id"]): e for e in json.loads(args.data.read_text(encoding="utf-8"))}
    finished: dict[str, Path] = {}
    answers: dict[str, dict] = {}
    for run in args.runs:
        for row in _rows(run / "episodes.jsonl"):
            finished[row["episode_id"]] = run
        # A scenario that was restarted wrote its questions again; the last row wins.
        for row in _rows(run / f"answers_{args.pass_name}.jsonl"):
            answers[row["question_id"]] = row
        if args.pass_name == "single":
            for row in _rows(run / "retrievals.jsonl"):
                if row["question_id"] in answers:
                    answers[row["question_id"]]["retrieved_context"] = row["memory"]

    args.out.mkdir(parents=True, exist_ok=True)
    agent_type = f"knoggin-{args.pass_name}"
    model_tag = args.model.replace("/", "-")
    missing = []
    for episode_id, run in sorted(finished.items()):
        episode = raw[episode_id]
        output = {
            "episode_id": int(episode_id.split("_")[1]),
            "domain": episode["domain"],
            "root": episode.get("root", ""),
            "config": {"agent_type": agent_type, "agent_model": args.model},
        }
        for checkpoint in ("before", "after"):
            rows = []
            for index, question in enumerate(episode[f"{checkpoint}_questions"]["questions"]):
                qid = f"{episode_id}-{checkpoint}-{index}"
                answer = answers.get(qid)
                if answer is None:
                    missing.append(qid)
                rows.append({**question,
                             "agent_answer": (answer or {}).get("answer", ""),
                             "retrieved_context": (answer or {}).get("retrieved_context", "")})
            output[f"{checkpoint}_answers"] = rows
        snapshots = run / "snapshots" / episode_id
        output["memory_snapshots"] = {
            f"{c}_questions": (snapshots / f"{c}.md").read_text(encoding="utf-8")
            if (snapshots / f"{c}.md").exists() else ""
            for c in ("before", "after")
        }
        output["gold_facts"] = [fact for s in episode["sessions"] if s.get("type") == "evidence"
                                for fact in s.get("gold_facts", [])]
        prefix = PREFIX[episode["domain"]]
        number = output["episode_id"]
        path = args.out / f"agent_{prefix}_{number:03d}_{agent_type}_{model_tag}.json"
        path.write_text(json.dumps(output, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"{len(finished)} scenarios written to {args.out}; {len(missing)} questions without an answer")
    if missing:
        print("  missing:", ", ".join(missing[:20]), "..." if len(missing) > 20 else "")
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(main())
