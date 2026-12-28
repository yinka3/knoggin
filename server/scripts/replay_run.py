#!/usr/bin/env python3
"""Replay a captured agent run against the current code and compare.

Runs are captured as they happen (developer_settings.run_capture). This reads
one back from DATABASE_URL, builds it again and serves its recorded tool
results, then reports tokens per step, steps taken and the final answers.

    python scripts/replay_run.py --list
    python scripts/replay_run.py RUN_ID
    python scripts/replay_run.py RUN_ID --model live --tools lenient --grade

--model recorded (default) plays the recorded model outputs back: free, no
model call, for prompt rendering and budget changes. --model live asks the
configured agent model at each step, for planning and tool-choice changes; it
spends against the spending cap like any run. --tools strict (default) stops
at the first tool call the original run did not make; lenient tells the agent
there is no recorded result and goes on. --grade asks the merge model to score
both answers on a fixed rubric (spends too). --tool-disclosure full or
tiered replays the run with its tools shown that way instead of as recorded;
with --model recorded it measures the prompt saving, with --model live also
whether the agent still finds the tools it needs.

Nothing is written to the database.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Literal

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, Field

SERVER_ROOT = Path(__file__).resolve().parents[1]
REPOSITORY_ROOT = SERVER_ROOT.parent
sys.path.insert(0, str(SERVER_ROOT / "src"))

from common.api_keys import llm_api_key  # noqa: E402
from common.schema.settings import RootConfig  # noqa: E402
from core.agent.replay import load_recorded_run, replay  # noqa: E402
from infrastructure.llm_client import LLMService, effective_base_url  # noqa: E402
from infrastructure.postgres_client import PostgresClient  # noqa: E402

GRADER = """You compare two answers to the same question, given the evidence the
first run gathered. Score each from 1 to 5 on:
- grounded: every claim is supported by the evidence; nothing is invented.
- covers: it answers what was asked, completely.
Then say which is better overall, or "same". Judge content, not length or style."""


class AnswerScore(BaseModel):
    grounded: int = Field(ge=1, le=5)
    covers: int = Field(ge=1, le=5)


class Grade(BaseModel):
    original: AnswerScore
    replay: AnswerScore
    better: Literal["original", "replay", "same"]
    reason: str


def _service(config: RootConfig, postgres: PostgresClient) -> LLMService:
    llm = config.llm
    return LLMService(
        api_key=llm_api_key(effective_base_url(llm.base_url)),
        agent_model=llm.agent_model, extraction_model=llm.extraction_model,
        merge_model=llm.merge_model, small_model=llm.small_model, small_model_url=llm.small_model_url,
        spending_budget=llm.spending_budget,
        base_url=llm.base_url, request_timeout_seconds=llm.request_timeout_seconds,
        thinking=llm.thinking, planning_thinking_tokens=llm.planning_thinking_tokens,
        step_thinking_tokens=llm.step_thinking_tokens,
        # Live replays and grading count against the same spending cap.
        postgres_client=postgres,
    )


def _evidence(recorded, limit: int = 40_000) -> str:
    parts = [
        f"{payload['tool']}({json.dumps(payload['args'], default=str)}): "
        f"{json.dumps(payload.get('result', payload.get('error')), default=str)}"
        for kind, payload in recorded.events if kind == "tool_result"
    ]
    return "\n\n".join(parts)[:limit]


async def _grade(service: LLMService, recorded, report) -> dict:
    grade = await service.generate_structured(
        response_model=Grade, system=GRADER, model=service.merge_model, temperature=0,
        user=(
            f"QUESTION:\n{recorded.inputs.get('question')}\n\n"
            f"EVIDENCE:\n{_evidence(recorded)}\n\n"
            f"ORIGINAL ANSWER:\n{report['original']['final_content'] or '(none)'}\n\n"
            f"REPLAY ANSWER:\n{report['replay']['final_content'] or '(none)'}"
        ),
    )
    return grade.model_dump()


async def _list(postgres: PostgresClient, limit: int) -> None:
    rows = await postgres.fetch_all(
        """SELECT run_id, project_id, status, started_at, truncated,
                  left(inputs ->> 'question', 80) AS question
           FROM public.agent_run_captures ORDER BY started_at DESC LIMIT %s""",
        (limit,),
    )
    for row in rows:
        flag = " (truncated)" if row["truncated"] else ""
        print(f"{row['run_id']}  {row['started_at']:%Y-%m-%d %H:%M}  {row['status']:<13}"
              f" {row['project_id']}  {row['question']!r}{flag}")


async def _main(args: argparse.Namespace) -> int:
    load_dotenv(REPOSITORY_ROOT / ".env")
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        print("DATABASE_URL is not set", file=sys.stderr)
        return 2
    postgres = PostgresClient(dsn=dsn)
    await postgres.connect()
    try:
        exists = await postgres.fetch_one(
            "SELECT to_regclass('public.agent_run_captures') IS NOT NULL AS present"
        )
        if not exists["present"]:
            print("No run captures here yet: start Knoggin once so it applies "
                  "migration 0029, then run the agent.", file=sys.stderr)
            return 1
        if args.list:
            await _list(postgres, args.limit)
            return 0
        config = RootConfig.model_validate(
            yaml.safe_load(args.config.read_text()) or {} if args.config.exists() else {}
        )
        service = _service(config, postgres)
        await service.load_tokenizer()
        recorded = await load_recorded_run(postgres, args.run_id)
        report = await replay(
            recorded, model=args.model, tools=args.tools,
            count_tokens=service.count_tokens,
            live_llm=service if args.model == "live" else None,
            agent_model=args.agent_model,
            tiered_tools=(
                None if args.tool_disclosure == "recorded"
                else args.tool_disclosure == "tiered"
            ),
        )
        if args.grade:
            report["grade"] = await _grade(service, recorded, report)
        text = json.dumps(report, indent=2, default=str)
        if args.out:
            args.out.write_text(text)
        print(text)
        await service.close()
        return 0
    finally:
        await postgres.close()


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("run_id", nargs="?", help="a captured run (see --list)")
    parser.add_argument("--list", action="store_true", help="list recent captured runs")
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--model", choices=("recorded", "live"), default="recorded")
    parser.add_argument("--tools", choices=("strict", "lenient"), default="strict")
    parser.add_argument("--agent-model", help="replay with this model instead of the run's")
    parser.add_argument("--tool-disclosure", choices=("recorded", "full", "tiered"),
                        default="recorded", help="how working steps show their tools")
    parser.add_argument("--grade", action="store_true",
                        help="score both answers with the merge model")
    parser.add_argument("--out", type=Path, help="also write the report here")
    parser.add_argument(
        "--config", type=Path, default=REPOSITORY_ROOT / "config" / "knoggin.yml",
    )
    args = parser.parse_args()
    if not args.list and not args.run_id:
        parser.error("give a run id, or --list")
    return asyncio.run(_main(args))


if __name__ == "__main__":
    raise SystemExit(main())
