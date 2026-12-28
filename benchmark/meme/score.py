"""Score MEME judge.py results the way the paper's main table does.

ER, Agg and Tr: share of after-change questions passed. Del, Cas and Abs: share
that are "real" passes (the before-change question was also passed). Overall
is the mean of the six.

  python score.py eval_results/single [more dirs...] [--drop-v11 meme_v1.0.json meme_v1.1.json]
"""

import argparse
import json
import re
from collections import defaultdict
from pathlib import Path

TASKS = ("ER", "Agg", "Tr", "Del", "Cas", "Abs")
REAL_PASS = {"Del", "Cas", "Abs"}
NAME = re.compile(r"^eval_(pl|sw)_(\d{3})_")


def _removed_in_v11(v10: Path, v11: Path) -> set[tuple[str, str, str]]:
    """(scenario, checkpoint, question) rows that MEME v1.1 dropped as mislabeled."""

    old = {e["episode_id"]: e for e in json.loads(v10.read_text(encoding="utf-8"))}
    new = {e["episode_id"]: e for e in json.loads(v11.read_text(encoding="utf-8"))}
    removed = set()
    for episode_id, episode in old.items():
        for checkpoint in ("before", "after"):
            kept = {q["question"] for q in new[episode_id][f"{checkpoint}_questions"]["questions"]}
            for q in episode[f"{checkpoint}_questions"]["questions"]:
                if q["question"] not in kept:
                    removed.add((episode_id, checkpoint, q["question"]))
    return removed


def _entity(answer: dict) -> str:
    return list(answer["entity_values"].keys())[0]


def score(files: list[Path], removed: set) -> dict:
    counts = {"all": defaultdict(lambda: [0, 0]), "pl": defaultdict(lambda: [0, 0]),
              "sw": defaultdict(lambda: [0, 0])}
    before = {"all": [0, 0], "pl": [0, 0], "sw": [0, 0]}
    scenarios = {"all": 0, "pl": 0, "sw": 0}
    for path in files:
        match = NAME.match(path.name)
        domain, number = match.group(1), match.group(2)
        episode_id = f"{domain}_{number}"
        result = json.loads(path.read_text(encoding="utf-8"))
        keep_before = [a for a in result["before_answers"]
                       if (episode_id, "before", a["question"]) not in removed]
        keep_after = [a for a in result["after_answers"]
                      if (episode_id, "after", a["question"]) not in removed]
        passed_before = {_entity(a): bool(a.get("u_pass")) for a in keep_before}
        for group in ("all", domain):
            scenarios[group] += 1
            for a in keep_before:
                if a["task_type"].split(" (")[0] != "ER":
                    before[group][0] += bool(a.get("u_pass"))
                    before[group][1] += 1
            for a in keep_after:
                task = a["task_type"].split(" (")[0]
                ok = bool(a.get("u_pass"))
                if task in REAL_PASS:
                    ok = ok and passed_before.get(_entity(a), False)
                counts[group][task][0] += ok
                counts[group][task][1] += 1
    table = {}
    for group, by_task in counts.items():
        row = {task: (by_task[task][0] / by_task[task][1] if by_task[task][1] else None)
               for task in TASKS}
        present = [v for v in row.values() if v is not None]
        row["overall"] = sum(present) / len(present) if present else None
        row["before"] = before[group][0] / before[group][1] if before[group][1] else None
        row["scenarios"] = scenarios[group]
        row["n"] = {task: by_task[task][1] for task in TASKS}
        table[group] = row
    return table


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("dirs", type=Path, nargs="+")
    parser.add_argument("--drop-v11", type=Path, nargs=2, metavar=("V10", "V11"),
                        help="leave out the questions MEME v1.1 removed")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    removed = _removed_in_v11(*args.drop_v11) if args.drop_v11 else set()
    files = sorted(p for d in args.dirs for p in d.glob("eval_*.json"))
    table = score(files, removed)
    if args.json:
        print(json.dumps(table, indent=2))
        return
    print("|  | Scenarios | Before | " + " | ".join(TASKS) + " | Overall |")
    print("|---|---:|---:|" + "---:|" * (len(TASKS) + 1))
    for group in ("all", "pl", "sw"):
        row = table[group]
        if not row["scenarios"]:
            continue
        cells = [f"{row[t]:.2f}" if row[t] is not None else "–" for t in TASKS]
        before = f"{row['before']:.0%}" if row["before"] is not None else "–"
        print(f"| {group} | {row['scenarios']} | {before} | " + " | ".join(cells)
              + f" | **{row['overall']:.2f}** |")
    print("questions per task:", table["all"]["n"])


if __name__ == "__main__":
    main()
