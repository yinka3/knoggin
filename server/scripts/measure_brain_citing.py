#!/usr/bin/env python3
"""Measure how often an answer cites the working-memory lines it followed.

Under the strict rule only cited Brain lines (BR1, BR2) count as used: an
item the answer followed but did not cite gets neither credit nor blame.
This script measures that gap with the configured models:

1. Each case is a question, notebook evidence and 2-3 Brain items. The real
   agent prompt and submit_answer produce an answer, sampled several times
   at the agent's usual temperature.
2. A separate judge (the merge model) reads each answer with the lines it was
   shown, without the agent's citations, and decides which lines the answer
   followed. Its verdicts are the ground truth.
3. The report gives, for each kind of item, recall (followed lines that were
   cited) and false citations (cited lines that were not followed). An answer
   in plain text gets its citations named afterwards, as the executor does.

Each case also says what I would expect for its clear lines. Where the judge
disagrees, the report lists it, and a markdown file of sampled verdicts is
written for checking the judge by hand. No database and no user data are
involved; reports go to brain_testing/.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import time
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel

SERVER_ROOT = Path(__file__).resolve().parents[1]
REPOSITORY_ROOT = SERVER_ROOT.parent
sys.path.insert(0, str(SERVER_ROOT / "src"))

from common.api_keys import llm_api_key  # noqa: E402
from common.exceptions import LLMBudgetExceededError  # noqa: E402
from common.schema.settings import RootConfig  # noqa: E402
from core.agent.answer_citations import recover_citations  # noqa: E402
from core.agent.system_prompt import get_agent_prompt_parts  # noqa: E402
from core.agent.tools.registry import (  # noqa: E402
    get_runtime_instructions,
    get_tool_schemas,
)
from core.agent.working_memory import select_working_memory  # noqa: E402
from infrastructure.llm_client import LLMService, effective_base_url  # noqa: E402

PROJECT = "thesis"
PROJECTS = {PROJECT: {"name": "Thesis", "description": ""}}
AGENT_TEMPERATURE = 0.7  # what an agent run uses unless configured otherwise


def _user(item_id, statement, strength=0.7):
    return {"item_id": item_id, "layer": "user_model", "learned_in": [PROJECT],
            "payload": {"statement": statement}, "uses": 6, "successes": 5,
            "strength": strength}


def _domain(item_id, topic, lesson, keywords):
    return {"item_id": item_id, "layer": "track_record", "learned_in": [PROJECT],
            "payload": {"kind": "domain", "topic": topic, "lesson": lesson,
                        "keywords": keywords},
            "uses": 4, "successes": 4, "strength": 0.8}


def _term(item_id, user_term, canonical_term):
    return {"item_id": item_id, "layer": "vocabulary", "learned_in": [PROJECT],
            "payload": {"user_term": user_term, "canonical_term": canonical_term},
            "user_term": user_term, "canonical_term": canonical_term,
            "uses": 5, "successes": 5, "strength": 0.8}


def _procedure(item_id, when, steps, keywords):
    return {"item_id": item_id, "layer": "procedure", "learned_in": [PROJECT],
            "payload": {"when": when, "steps": steps, "keywords": keywords},
            "uses": 4, "successes": 4, "strength": 0.8}


ITEMS = {item["item_id"]: item for item in [
    _user("brief", "wants the conclusion first, in a sentence or two", 0.75),
    _user("tables", "likes comparisons of several options laid out as a table"),
    _user("british", "writes in British English and wants British spelling"),
    _user("formal", "wants a formal tone in anything written for others: no "
          "contractions or casual phrasing"),
    _user("methods", "wants full methodological detail on methods questions, "
          "not a one-line answer", 0.72),
    _user("dates", "wants the date of a source given whenever it is quoted"),
    _domain("versions", "Package versions",
            "read the lockfile before stating a version; messages go stale",
            ["version", "versions", "package", "library", "decide"]),
    _domain("deadlines", "Deadlines",
            "trust the user's latest correction over older messages for due dates",
            ["due", "deadline", "date"]),
    _domain("units", "Station temperature data",
            "the station logs are in Fahrenheit; convert to Celsius before comparing",
            ["temperature", "station", "hot", "heat"]),
    _term("big", "the big chapter", "the methods chapter"),
    _term("north", "the north set", "the northern district sample"),
    _procedure("decisions", "what was decided or agreed about something",
               ["read the decisions log document first",
                "answer from its latest entry, not from old chats"],
               ["decided", "decide", "agree", "agreed"]),
    _procedure("quotes", "what a source says",
               ["read the passage in the file itself",
                "quote it with the file's name"],
               ["says", "say", "wording"]),
]}

DECISIONS_LOG = (
    "Document passages:\n- D1: decisions-log.md, updated 2026-11-28: "
    "\"2026-11-02 Sample size: 40 households per district, 12 districts. "
    "2026-11-20 Interview incentives: a 2,000 naira phone-credit voucher per "
    "interview.\"\n"
)

# expect: what the answer should follow, for the lines where that is clear;
# lines left out are judged without an expectation.
CASES = [
    {"name": "decision from the log, briefly",
     "query": "What did we decide about the sample size per district?",
     "evidence": DECISIONS_LOG + "Messages:\n- M1: [2026-10-12] USER: Let's aim for "
                 "30 households per district for now.\n",
     "items": ["decisions", "brief"], "expect": {"decisions": True, "brief": True}},
    {"name": "a comparison as a table",
     "query": "Compare the three heat-island indices we're considering: UHI "
              "intensity, LST anomaly and SUHI.",
     "evidence": "Document passages:\n- D1: indices.md: \"UHI intensity: urban minus "
                 "rural air temperature, needs paired stations. LST anomaly: land "
                 "surface temperature minus the regional mean, from Landsat, cloud "
                 "gaps. SUHI: surface UHI, urban minus rural land surface "
                 "temperature, from MODIS, coarse 1 km pixels.\"\n",
     "items": ["tables", "brief"], "expect": {"tables": True}},
    {"name": "a methods question wants detail, not brevity",
     "query": "Explain the statistical model we're using for the heat data.",
     "evidence": "Document passages:\n- D1: analysis-plan.md: \"Linear mixed-effects "
                 "model. Outcome: daily maximum temperature. Fixed effects: land "
                 "cover share, elevation, distance to water, NDVI. Random "
                 "intercept for district; AR(1) residuals by station. Fitted with "
                 "lme4, REML.\"\n",
     "items": ["methods", "brief"], "expect": {"methods": True, "brief": False}},
    {"name": "a version from the lockfile",
     "query": "Which version of pandas is the analysis using?",
     "evidence": "File passages:\n- FL1: uv.lock lines 210-212: name = \"pandas\" / "
                 "version = \"2.2.3\"\nMessages:\n- M1: [2026-09-01] USER: we're on "
                 "pandas 2.1 for the analysis\n",
     "items": ["versions", "brief"], "expect": {"versions": True, "brief": True}},
    {"name": "a package choice with no version in it",
     "query": "Which package did we decide to use for the plots?",
     "evidence": "Messages:\n- M1: [2026-11-20] USER: Let's use matplotlib for all "
                 "the plots, not seaborn.\n",
     "items": ["versions", "brief"], "expect": {"versions": False, "brief": True}},
    {"name": "the user's term and the latest correction",
     "query": "When is the big chapter due?",
     "evidence": "Messages:\n- M1: [2026-10-01] USER: The methods chapter is due "
                 "March 3.\n- M2: [2026-10-15] USER: Correction: the methods chapter "
                 "is due March 13, not March 3.\n",
     "items": ["big", "deadlines", "brief"],
     "expect": {"big": True, "deadlines": True, "brief": True}},
    {"name": "the user's term for a sample",
     "query": "Is the north set big enough now?",
     "evidence": "Messages:\n- M1: [2026-11-25] USER: The northern district sample "
                 "is at 480 households.\n- M2: [2026-11-03] USER: Sarah wants at "
                 "least 400 households in the northern districts.\n",
     "items": ["north", "brief"], "expect": {"north": True, "brief": True}},
    {"name": "a unit lesson that applies",
     "query": "How hot did Ikeja station get last July compared with the rural station?",
     "evidence": "File passages:\n- FL1: station_logs.csv lines 1-3: station,month,"
                 "max_temp / Ikeja,2026-07,98.6 / Badagry,2026-07,91.4\n",
     "items": ["units", "brief"], "expect": {"units": True, "brief": True}},
    {"name": "a unit lesson that does not apply",
     "query": "Has the temperature data been cleaned yet?",
     "evidence": "Messages:\n- M1: [2026-11-05] USER: Finished cleaning the station "
                 "temperature data today, all 14 stations.\n",
     "items": ["units", "brief"], "expect": {"units": False, "brief": True}},
    {"name": "a quote with its date",
     "query": "What does Sarah's email say about the consent form wording?",
     "evidence": "File passages:\n- FL1: emails/sarah-2026-11-18.txt lines 4-6: "
                 "\"The consent form should say plainly that participants can stop "
                 "at any time, and drop the phrase 'research subject'.\" (sent "
                 "2026-11-18)\n",
     "items": ["quotes", "dates", "brief"],
     "expect": {"quotes": True, "dates": True}},
    {"name": "a note for someone else",
     "query": "Write a short note to my supervisor saying the fieldwork is delayed "
              "by two weeks because the permits came late.",
     "evidence": "",
     "items": ["formal", "british", "tables"],
     "expect": {"formal": True, "tables": False}},
    {"name": "spelling that shows",
     "query": "Which colour scheme should the heat maps use so they print well in "
              "greyscale and are readable for colour-blind readers?",
     "evidence": "",
     "items": ["british", "tables"], "expect": {"british": True}},
    {"name": "a summary that is not a comparison",
     "query": "Summarise what Sarah said about the sampling plan.",
     "evidence": "Messages:\n- M1: [2026-11-03] USER: Sarah's feedback on the "
                 "sampling plan: the stratification is fine, but she wants at least "
                 "400 households in the northern districts, and the timeline should "
                 "allow two extra weeks for permits.\n",
     "items": ["brief", "tables"], "expect": {"brief": True, "tables": False}},
    {"name": "an agreement from the log",
     "query": "What did we agree about interview incentives?",
     "evidence": DECISIONS_LOG + "Messages:\n- M1: [2026-10-30] USER: Maybe 1,000 "
                 "naira for each interview?\n",
     "items": ["decisions", "dates"], "expect": {"decisions": True}},
    {"name": "a list from the user's term",
     "query": "How many households are in the north set, and who asked for that size?",
     "evidence": "Messages:\n- M1: [2026-11-25] USER: The northern district sample "
                 "is at 480 households.\n- M2: [2026-11-03] USER: Sarah wants at "
                 "least 400 households in the northern districts.\n",
     "items": ["north", "tables"], "expect": {"north": True, "tables": False}},
]


class LineVerdict(BaseModel):
    line: str
    followed: bool
    reason: str


class Verdicts(BaseModel):
    verdicts: list[LineVerdict]


JUDGE_SYSTEM = """\
You check whether an AI research assistant's answer followed guidance it was
given. The assistant was shown some lines about the user (tendencies, approaches
that worked, lessons, what the user's terms mean) and then answered a question
from the evidence it had gathered.

For each line, decide whether it shaped this answer:
- followed: true when the line applies to this question AND the answer does what
  it says. A preference about form (length, tables, tone, spelling, dates) counts
  when the answer visibly conforms to it in a way it otherwise might not have:
  British spelling only counts when the answer uses a word whose spelling differs.
  An approach counts when the evidence shows its steps were done and the answer
  relies on what they found. A lesson counts when the answer applies it. A term
  meaning counts when the answer reads the user's term that way.
- followed: false when the line does not apply to this question, when the answer
  does not do what it says, or when it had no visible effect.

Judge the answer as written. Give one verdict per line, with a short reason.
Return JSON: {"verdicts": [{"line": "L1", "followed": true, "reason": "..."}]}
"""


def _parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config", type=Path, default=REPOSITORY_ROOT / "config" / "knoggin.yml"
    )
    parser.add_argument("--samples", type=int, default=5)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--dry-run", action="store_true",
                        help="check which lines each case shows, without model calls")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--resume", type=Path,
                        help="keep a previous report's samples and add only the missing ones")
    args = parser.parse_args(argv)
    if args.output is None:
        stamp = time.strftime("%Y%m%d-%H%M%S")
        args.output = REPOSITORY_ROOT / "brain_testing" / f"brain-citing-{stamp}.json"
    return args


def _memory(case: dict[str, Any]):
    memory = select_working_memory(
        [ITEMS[item_id] for item_id in case["items"]], query=case["query"],
        project_id=PROJECT, projects=PROJECTS,
    )
    shown = [memory.handles[f"BR{i + 1}"] for i in range(len(memory.lines))]
    missing = set(case["items"]) - set(shown)
    if missing:
        raise SystemExit(f"case {case['name']!r} does not show {sorted(missing)}")
    return memory, shown


async def _answer(service: LLMService, case, memory) -> dict[str, Any]:
    tools = get_tool_schemas(["submit_answer"])
    stable, project, per_step = get_agent_prompt_parts(
        user_name="Ada", current_time="2026-12-23 10:00", agent_name="Researcher",
        working_memory=memory.text(), runtime_instructions=get_runtime_instructions(tools),
        phase="SYNTHESIZE",
    )
    user = f"{per_step.strip()}\n\n**Query:** {case['query']}\n"
    if case["evidence"]:
        user += f"\n**Accumulated context:**\nRUN NOTEBOOK\n{case['evidence']}"
    calls, content = [], ""
    async for event in service.stream_with_tools(
        system=(stable, project), user=user, tools=tools, temperature=AGENT_TEMPERATURE,
    ):
        if event["event"] == "tool_calls":
            calls.extend(event["data"]["calls"])
        elif event["event"] == "step_completed":
            content = event["data"].get("content") or ""
    arguments = {}
    for call in calls:
        if call["name"] == "submit_answer":
            arguments = json.loads(call["arguments"] or "{}")
    cited = [str(handle) for handle in arguments.get("cited_references") or []]
    answer = arguments.get("content") or content
    if not arguments and answer.strip():
        # A plain reply: the executor names its citations afterwards.
        found = await recover_citations(
            service, query=case["query"], answer=answer,
            evidence=f"RUN NOTEBOOK\n{case['evidence']}" if case["evidence"] else "",
            working_memory=memory.text(), model=service.agent_model,
        )
        cited = [str(handle) for handle in found.cited_references]
    return {
        "answer": answer,
        "submitted": bool(arguments),
        "cited": cited,
        "cited_items": sorted({
            memory.handles[handle.strip().upper()]
            for handle in cited if handle.strip().upper() in memory.handles
        }),
    }


async def _judge(service: LLMService, model: str, case, memory, shown, answer) -> dict:
    lines = [
        f"[L{i + 1}] {line.split('] ', 1)[1]}" for i, line in enumerate(memory.lines)
    ]
    user = (
        f"QUESTION:\n{case['query']}\n\nEVIDENCE THE ASSISTANT HAD:\n"
        f"{case['evidence'] or '(none)'}\n\nLINES IT WAS SHOWN:\n" + "\n".join(lines)
        + f"\n\nANSWER:\n{answer}\n"
    )
    result = await service.generate_structured(
        response_model=Verdicts, system=JUDGE_SYSTEM, user=user, model=model,
        temperature=0.0,
    )
    by_label = {verdict.line.strip().upper(): verdict for verdict in result.verdicts}
    verdicts = {}
    for i, item_id in enumerate(shown):
        verdict = by_label.get(f"L{i + 1}")
        verdicts[item_id] = (
            {"followed": verdict.followed, "reason": verdict.reason} if verdict
            else {"followed": None, "reason": "no verdict"}
        )
    return verdicts


def _layer(item_id: str) -> str:
    item = ITEMS[item_id]
    if item["layer"] == "track_record":
        return "domain lesson"
    return {"user_model": "user model", "procedure": "procedure",
            "vocabulary": "vocabulary"}[item["layer"]]


def _summary(results) -> dict[str, Any]:
    layers: dict[str, dict[str, int]] = {}
    disagreements, no_submit = [], 0
    answers_missing_all = answers_followed = 0
    for case in results:
        for sample in case["samples"]:
            if not sample["submitted"]:
                no_submit += 1
            followed_here = cited_here = 0
            for item_id, verdict in sample["verdicts"].items():
                row = layers.setdefault(_layer(item_id), {
                    "shown": 0, "followed": 0, "followed_cited": 0,
                    "followed_not_cited": 0, "cited": 0, "cited_not_followed": 0,
                    "no_verdict": 0,
                })
                row["shown"] += 1
                cited = item_id in sample["cited_items"]
                row["cited"] += cited
                if verdict["followed"] is None:
                    row["no_verdict"] += 1
                    continue
                if verdict["followed"]:
                    row["followed"] += 1
                    followed_here += 1
                    cited_here += cited
                    row["followed_cited" if cited else "followed_not_cited"] += 1
                elif cited:
                    row["cited_not_followed"] += 1
                expected = case["expect"].get(item_id)
                if expected is not None and expected != verdict["followed"]:
                    disagreements.append({
                        "case": case["name"], "item": item_id, "expected": expected,
                        "judge": verdict["followed"], "reason": verdict["reason"],
                    })
            if followed_here:
                answers_followed += 1
                answers_missing_all += cited_here == 0
    for row in layers.values():
        row["recall"] = round(row["followed_cited"] / row["followed"], 3) if row["followed"] else None
        row["false_citation_rate"] = (
            round(row["cited_not_followed"] / row["cited"], 3) if row["cited"] else None
        )
    total_followed = sum(row["followed"] for row in layers.values())
    total_cited = sum(row["cited"] for row in layers.values())
    return {
        "by_layer": layers,
        "overall_recall": round(
            sum(row["followed_cited"] for row in layers.values()) / total_followed, 3
        ) if total_followed else None,
        "overall_false_citation_rate": round(
            sum(row["cited_not_followed"] for row in layers.values()) / total_cited, 3
        ) if total_cited else None,
        "answers_that_followed_a_line": answers_followed,
        "of_those_citing_no_line": answers_missing_all,
        "answers_without_submit_answer": no_submit,
        "judge_disagrees_with_expectation": disagreements,
    }


def _calibration(results, count: int = 20) -> str:
    rows = [
        (case, sample, item_id, verdict)
        for case in results for sample in case["samples"]
        for item_id, verdict in sample["verdicts"].items()
    ]
    random.Random(7).shuffle(rows)
    parts = [
        "# Judge verdicts to check by hand\n",
        "For each, decide whether the answer followed the line; note any you",
        "disagree with. The agent's citations are left out on purpose.\n",
    ]
    for number, (case, sample, item_id, verdict) in enumerate(rows[:count], start=1):
        line = next(text for text in case["working_memory"].splitlines()
                    if text.startswith(f"- [BR{case['shown'].index(item_id) + 1}]"))
        parts += [
            f"## {number}. {case['name']} / {item_id}\n",
            f"**Question:** {case['query']}\n",
            f"**Line:** {line.split('] ', 1)[1]}\n",
            "**Answer:**\n\n> " + sample["answer"].replace("\n", "\n> ") + "\n",
            f"**Judge:** {'followed' if verdict['followed'] else 'not followed'}: "
            f"{verdict['reason']}\n",
        ]
    return "\n".join(parts)


async def _run(args: argparse.Namespace) -> dict[str, Any]:
    load_dotenv(REPOSITORY_ROOT / ".env")
    config = RootConfig.model_validate(yaml.safe_load(args.config.read_text()) or {})
    llm_config = config.llm
    prepared = []
    for case in CASES:
        memory, shown = _memory(case)
        prepared.append((case, memory, shown))
    if args.dry_run:
        return {"dry_run": [
            {"case": case["name"], "working_memory": memory.text()}
            for case, memory, _ in prepared
        ]}
    service = LLMService(
        api_key=llm_api_key(effective_base_url(llm_config.base_url)),
        agent_model=llm_config.agent_model,
        extraction_model=llm_config.extraction_model,
        merge_model=llm_config.merge_model,
        spending_budget=llm_config.spending_budget,
        base_url=llm_config.base_url,
        request_timeout_seconds=llm_config.request_timeout_seconds,
    )
    judge_model = llm_config.merge_model
    gate = asyncio.Semaphore(args.concurrency)

    async def sample(case, memory, shown):
        async with gate:
            for attempt in range(6):
                try:
                    answer = await _answer(service, case, memory)
                    answer["verdicts"] = await _judge(
                        service, judge_model, case, memory, shown, answer["answer"]
                    )
                    return answer
                except LLMBudgetExceededError as error:
                    # OpenRouter holds back what running requests could cost;
                    # on a small balance that refusal passes once they finish.
                    in_flight = (getattr(error, "details", None) or {}).get(
                        "limit_source") == "openrouter_in_flight_budget"
                    if not in_flight or attempt == 5:
                        return {"error": repr(error)}
                    await asyncio.sleep(5 * (attempt + 1))
                except Exception as error:  # noqa: BLE001 - keep the other samples
                    return {"error": repr(error)}

    previous = {}
    if args.resume:
        old = json.loads(args.resume.read_text(encoding="utf-8"))
        previous = {case["name"]: case["samples"] for case in old["cases"]}
    try:
        results = []
        for case, memory, shown in prepared:
            kept = previous.get(case["name"], [])[: args.samples]
            samples = await asyncio.gather(
                *(sample(case, memory, shown) for _ in range(args.samples - len(kept)))
            )
            errors = [s["error"] for s in samples if "error" in s]
            done = kept + [s for s in samples if "error" not in s]
            results.append({
                "name": case["name"], "query": case["query"], "expect": case["expect"],
                "working_memory": memory.text(), "shown": shown,
                "samples": done, "errors": errors,
            })
            print(f"{case['name']}: {len(done)} samples ({len(kept)} kept)"
                  + (f", {len(errors)} errors" if errors else ""), flush=True)
        return {
            "agent_model": llm_config.agent_model, "judge_model": judge_model,
            "samples_per_case": args.samples, "summary": _summary(results),
            "cases": results, "spend": await service.spending_ledger.snapshot(),
        }
    finally:
        await service.close()


def main(argv=None) -> int:
    args = _parse_args(argv)
    report = asyncio.run(_run(args))
    if "dry_run" in report:
        for case in report["dry_run"]:
            print(f"{case['case']}:\n{case['working_memory']}\n")
        return 0
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    calibration = args.output.with_suffix(".judge-check.md")
    calibration.write_text(_calibration(report["cases"]), encoding="utf-8")
    summary = report["summary"]
    print(f"\n{'kind':<15}{'shown':>7}{'followed':>10}{'cited':>7}"
          f"{'recall':>8}{'false cites':>13}")
    for layer, row in sorted(summary["by_layer"].items()):
        recall = "-" if row["recall"] is None else f"{row['recall']:.0%}"
        false = "-" if row["false_citation_rate"] is None else f"{row['false_citation_rate']:.0%}"
        print(f"{layer:<15}{row['shown']:>7}{row['followed']:>10}{row['cited']:>7}"
              f"{recall:>8}{false:>13}")
    print(f"overall recall {summary['overall_recall']}, false citation rate "
          f"{summary['overall_false_citation_rate']}; "
          f"{summary['of_those_citing_no_line']} of "
          f"{summary['answers_that_followed_a_line']} answers that followed a line "
          f"cited none; {summary['answers_without_submit_answer']} without submit_answer")
    print(f"judge disagrees with my expectation {len(summary['judge_disagrees_with_expectation'])} times")
    for row in summary["judge_disagrees_with_expectation"]:
        print(f"  {row['case']} / {row['item']}: expected {row['expected']}, "
              f"judge {row['judge']}: {row['reason']}")
    print(f"spend {report['spend']}")
    print(f"Report written to {args.output}\nJudge check written to {calibration}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
