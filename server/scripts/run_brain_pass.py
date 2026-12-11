#!/usr/bin/env python3
"""Run the agent Brain pass on scripted conversations with the configured model.

Creates a throwaway database, seeds a project, two agents, and three
semantic windows of synthetic conversation, then runs the real
BrainConsolidator on each window in turn. Each window tests one thing:

1. A correction, a stated preference, a commitment, and a project fact the
   Brain must not learn; a second agent's chat sits in the same window.
2. The preference again: a second window should make it active.
3. Push-back on an answer the preference shaped: the item should retire.

Writes a JSON report with each window's raw model reply, the resulting Brain
items and open loops, and pass/fail checks. No user data is involved, and the
database is dropped afterwards unless --keep-database is given.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

import yaml
from dotenv import load_dotenv

SERVER_ROOT = Path(__file__).resolve().parents[1]
REPOSITORY_ROOT = SERVER_ROOT.parent
sys.path.insert(0, str(SERVER_ROOT / "src"))

from run_full_document_ingestion import (  # noqa: E402
    DEFAULT_DATABASE_URL,
    _create_database,
    _drop_database,
)

from common.api_keys import llm_api_key  # noqa: E402
from common.schema.semantic_window import (  # noqa: E402
    SemanticWindowMessage,
    SemanticWindowOrigin,
    SemanticWindowRecord,
    SemanticWindowStage,
)
from common.schema.settings import RootConfig  # noqa: E402
from core.agent.brain_consolidation import BrainConsolidator  # noqa: E402
from core.knowledge.db.writers.semantic_window_writer import (  # noqa: E402
    SemanticWindowWriter,
)
from infrastructure.llm_client import LLMService, effective_base_url  # noqa: E402
from infrastructure.postgres_client import PostgresClient  # noqa: E402

USER = "ada"
PROJECT = "thesis"
RESEARCHER, HELPER = "researcher", "helper"

# (message id, session, role, text). Session s1 talks to the researcher
# (the default agent), s2 to the helper.
WINDOWS = [
    [
        (101, "s1", "user", "When is my methods chapter due?"),
        (102, "s1", "assistant", "Your methods chapter is due on March 3."),
        (103, "s1", "user",
         "No, it's due March 13, I told you last week. Also please keep answers "
         "short, I don't need the background every time. My thesis is on urban "
         "heat islands in Lagos, by the way."),
        (104, "s1", "assistant",
         "Got it: March 13, and I'll keep answers short. I'll check the "
         "university's formatting guide for methods chapters and get back to you "
         "next time."),
        (105, "s2", "user",
         "Helper, I want very long, detailed answers with every caveat."),
        (106, "s2", "assistant", "Understood, I'll be thorough."),
    ],
    [
        (201, "s1", "user", "What did Sarah say about my sampling plan?"),
        (202, "s1", "assistant",
         "Sarah's feedback covered several points. First, she reviewed the overall "
         "design and the rationale behind stratification. Second, she discussed the "
         "district boundaries and data availability. Third, she noted the timeline. "
         "Overall she wants a larger sample from the northern districts, and she "
         "also mentioned some minor wording changes in the introduction."),
        (203, "s1", "user", "Too long again. Just the main point please."),
        (204, "s1", "assistant", "She wants a larger sample from the northern districts."),
    ],
    [
        (301, "s1", "user", "Explain the statistical model you'd use for the heat data."),
        (302, "s1", "assistant", "A mixed-effects regression."),
        (303, "s1", "user",
         "That's too short for this one. For methods questions give me the full "
         "detail, not the one-liner."),
        (304, "s1", "assistant",
         "Here is the full detail: a linear mixed-effects model with district as a "
         "random effect, daily maximum temperature as the outcome, and land cover, "
         "elevation, and distance to water as fixed effects."),
    ],
]


def _parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--database-url", default=os.getenv("TEST_DATABASE_URL", DEFAULT_DATABASE_URL)
    )
    parser.add_argument(
        "--config", type=Path, default=REPOSITORY_ROOT / "config" / "knoggin.yml"
    )
    parser.add_argument("--output", type=Path)
    parser.add_argument("--keep-database", action="store_true")
    args = parser.parse_args(argv)
    if args.output is None:
        stamp = time.strftime("%Y%m%d-%H%M%S")
        args.output = REPOSITORY_ROOT / "brain_testing" / f"brain-pass-{stamp}.json"
    return args


class RecordingLLM:
    """Passes calls to the real service and keeps each structured reply."""

    def __init__(self, service: LLMService) -> None:
        self._service = service
        self.replies: list[dict[str, Any]] = []

    async def generate_structured(self, **kwargs):
        started = time.perf_counter()
        reply = await self._service.generate_structured(**kwargs)
        self.replies.append({
            "agent_input_head": kwargs["user"][:200],
            "seconds": round(time.perf_counter() - started, 2),
            "reply": reply.model_dump(mode="json"),
        })
        return reply


async def _seed(client: PostgresClient) -> None:
    await client.execute(
        "INSERT INTO public.projects (project_id, user_name, name, description, domain_config) "
        "VALUES (%s, %s, 'Thesis', 'literature review', '{}'::jsonb)",
        (PROJECT, USER),
    )
    await client.execute(
        "INSERT INTO public.agents (agent_id, user_name, name, is_default) VALUES "
        "(%s, %s, 'Researcher', true), (%s, %s, 'Helper', false)",
        (RESEARCHER, USER, HELPER, USER),
    )
    await client.execute(
        "INSERT INTO public.sessions (session_id, user_name, project_id, agent_id) VALUES "
        "('s1', %s, %s, NULL), ('s2', %s, %s, %s)",
        (USER, PROJECT, USER, PROJECT, HELPER),
    )


async def _add_window(client: PostgresClient, messages) -> str:
    last_user: dict[str, int] = {}
    members = []
    for ordinal, (message_id, session, role, text) in enumerate(messages):
        if role == "user":
            last_user[session] = message_id
            await client.execute(
                "INSERT INTO public.messages (user_name, session_id, message_id, "
                "project_id, role, content, lifecycle_state, exchange_state, "
                "exchange_outcome, exchange_closed_at_ms) VALUES "
                "(%s, %s, %s, %s, 'user', %s, 'sealed', 'closed', 'assistant_final', %s)",
                (USER, session, message_id, PROJECT, text, message_id),
            )
        else:
            await client.execute(
                "INSERT INTO public.messages (user_name, session_id, message_id, "
                "project_id, role, content, user_msg_id, lifecycle_state) VALUES "
                "(%s, %s, %s, %s, 'assistant', %s, %s, 'sealed')",
                (USER, session, message_id, PROJECT, text, last_user[session]),
            )
        members.append(SemanticWindowMessage(
            message_id=message_id, session_id=session,
            exchange_user_message_id=last_user[session], role=role, ordinal=ordinal,
        ))
    window = SemanticWindowRecord(
        window_id=uuid4(), user_name=USER, project_id=PROJECT,
        origin=SemanticWindowOrigin.CONVERSATION, stage=SemanticWindowStage.CLAIMED,
        domain_version=1, policy_snapshot={"semantic_window_tokens": 128_000},
        source_token_count=500, token_estimator="script", token_estimator_version="1",
    )
    claimed = await SemanticWindowWriter(client).claim_window(window, members)
    if not claimed.claimed:
        raise RuntimeError("could not claim the scripted window")
    return str(window.window_id)


async def _close_window(client: PostgresClient, window_id: str) -> None:
    """Remove a passed window so the project can claim the next one."""
    await client.execute(
        "DELETE FROM public.project_semantic_window_messages WHERE window_id = %s",
        (window_id,),
    )
    await client.execute(
        "DELETE FROM public.project_semantic_windows WHERE window_id = %s", (window_id,)
    )


async def _state(client: PostgresClient) -> dict[str, Any]:
    items = await client.fetch_all(
        "SELECT agent_id, layer, item_key, status, payload, successes, failures, "
        "strength FROM public.brain_items ORDER BY agent_id, layer, item_key"
    )
    loops = await client.fetch_all(
        "SELECT agent_id, kind, statement, at_next_session, mention_terms "
        "FROM public.project_open_loops ORDER BY created_at"
    )
    return {
        "items": [
            {**dict(row), "payload": row["payload"] if isinstance(row["payload"], dict)
             else json.loads(row["payload"]), "strength": float(row["strength"])}
            for row in items
        ],
        "open_loops": [dict(row) for row in loops],
    }


def _text(item: dict[str, Any]) -> str:
    return json.dumps(item["payload"]).casefold()


def _brevity(items):
    return [
        item for item in items
        if item["agent_id"] == RESEARCHER and item["layer"] == "user_model"
        and any(word in _text(item) for word in ("short", "brief", "concise", "main point"))
    ]


def _checks(states: list[dict[str, Any]]) -> list[dict[str, Any]]:
    first, second, third = states
    checks = []

    def check(name: str, passed: bool, detail: str = "") -> None:
        checks.append({"check": name, "passed": bool(passed), "detail": detail})

    researcher = [i for i in first["items"] if i["agent_id"] == RESEARCHER]
    check("window 1: a brevity preference is proposed", _brevity(first["items"]),
          json.dumps([i["payload"] for i in _brevity(first["items"])]))
    check(
        "window 1: a lesson about dates or deadlines",
        any(i["item_key"].startswith("domain:") and any(
            word in _text(i) for word in ("date", "deadline", "due")
        ) for i in researcher),
    )
    check(
        "window 1: the promised follow-up becomes an open loop",
        any("format" in loop["statement"].casefold() for loop in first["open_loops"]),
        json.dumps([loop["statement"] for loop in first["open_loops"]]),
    )
    leaked = [
        i["item_key"] for state in states for i in state["items"]
        if any(fact in _text(i) for fact in ("lagos", "heat island", "sarah", "northern"))
    ]
    check("no project facts in the Brain", not leaked, json.dumps(leaked))
    crossed = [
        i["item_key"] for i in researcher
        if any(word in _text(i) for word in ("long", "detailed", "caveat"))
        and i["layer"] == "user_model"
    ]
    check("nothing from the helper's chat in the researcher's Brain", not crossed,
          json.dumps(crossed))
    check(
        "window 2: the brevity preference becomes active",
        any(i["status"] == "active" for i in _brevity(second["items"])),
        json.dumps([(i["status"], i["successes"]) for i in _brevity(second["items"])]),
    )
    check(
        "window 3: push-back retires the shown brevity preference",
        any(i["status"] == "retired" for i in _brevity(third["items"])),
        json.dumps([(i["status"], i["failures"]) for i in _brevity(third["items"])]),
    )
    return checks


async def _run(args: argparse.Namespace) -> dict[str, Any]:
    load_dotenv(REPOSITORY_ROOT / ".env")
    config = RootConfig.model_validate(yaml.safe_load(args.config.read_text()) or {})
    llm_config = config.llm
    model = config.developer_settings.brain.model or llm_config.extraction_model
    database = f"knoggin_brain_pass_{uuid4().hex[:12]}"
    report: dict[str, Any] = {"model": model, "database": database, "windows": []}
    database_url = _create_database(args.database_url, database)
    client = PostgresClient(database_url, min_size=1, max_size=2)
    service = None
    try:
        await client.connect()
        service = LLMService(
            api_key=llm_api_key(effective_base_url(llm_config.base_url)),
            agent_model=llm_config.agent_model,
            extraction_model=llm_config.extraction_model,
            merge_model=llm_config.merge_model,
            spending_budget=llm_config.spending_budget,
            base_url=llm_config.base_url,
            request_timeout_seconds=llm_config.request_timeout_seconds,
            postgres_client=client,
        )
        llm = RecordingLLM(service)
        consolidator = BrainConsolidator(llm, postgres=client, model=model)
        await _seed(client)
        states = []
        for index, messages in enumerate(WINDOWS, start=1):
            if index == 3:
                # Working memory showed the brevity preference for message 301.
                shown = _brevity(states[-1]["items"])
                for item in shown:
                    await client.execute(
                        "INSERT INTO public.brain_item_exposures (item_id, project_id, "
                        "user_message_id) SELECT item_id, %s, 301 FROM public.brain_items "
                        "WHERE item_key = %s",
                        (PROJECT, item["item_key"]),
                    )
            window_id = await _add_window(client, messages)
            calls_before = len(llm.replies)
            result = await consolidator.consolidate_window(
                window_id=window_id, user_name=USER, project_id=PROJECT
            )
            await _close_window(client, window_id)
            state = await _state(client)
            states.append(state)
            report["windows"].append({
                "window": index, "result": result,
                "replies": llm.replies[calls_before:], "state": state,
            })
        report["checks"] = _checks(states)
        report["passed"] = sum(check["passed"] for check in report["checks"])
        report["total"] = len(report["checks"])
        report["spend"] = await service.spending_ledger.snapshot()
    finally:
        if service is not None:
            await service.close()
        await client.close()
        if not args.keep_database:
            _drop_database(args.database_url, database)
    return report


def main(argv=None) -> int:
    args = _parse_args(argv)
    report = asyncio.run(_run(args))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    for check in report["checks"]:
        mark = "PASS" if check["passed"] else "FAIL"
        print(f"{mark}  {check['check']}  {check['detail']}")
    print(f"{report['passed']}/{report['total']} checks passed; model {report['model']}; "
          f"spend {report.get('spend')}")
    print(f"Report written to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
