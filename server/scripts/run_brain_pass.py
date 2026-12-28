#!/usr/bin/env python3
"""Run the agent Brain pass on scripted conversations with the configured model.

Creates a throwaway database, seeds a project, two agents, and eight
semantic windows of synthetic conversation, then runs the real
BrainConsolidator on each window in turn. Each window tests one thing:

1. A correction, a stated preference, a commitment, and a project fact the
   Brain must not learn; a second agent's chat sits in the same window.
2. The preference again: a second window should make it active.
3. Push-back on an answer the preference shaped: the item should retire.
4. A correction about package versions: a domain lesson is proposed.
5. The same lesson in other words: it is confirmed, not copied.
6. The user replaces that lesson after an answer that followed it: the old
   lesson stops being active and the new one is proposed.
7. The message the date lesson came from was edited: the suspended lesson
   is retired, since nothing supports it any more.
8. The user rewords the message the new versions lesson came from but keeps
   what it says: the suspended lesson comes back on the user's own words
   (its E labels), though the window never mentions it.

Then two agent cases, with the real agent prompt and submit_answer, check
that an answer names the working-memory lines it followed (BR1) and only
those. Each is sampled five times, since citing varies between answers.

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
from core.agent.answer_citations import recover_citations  # noqa: E402
from core.agent.brain_consolidation import BrainConsolidator  # noqa: E402
from core.agent.brain_store import (  # noqa: E402
    changes_meaning,
    mark_messages_changed_in_brain,
)
from core.agent.system_prompt import get_agent_prompt_parts  # noqa: E402
from core.agent.tools.registry import (  # noqa: E402
    get_runtime_instructions,
    get_tool_schemas,
)
from core.agent.working_memory import select_working_memory  # noqa: E402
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
    [
        (401, "s1", "user", "Which version of pandas is the analysis on?"),
        (402, "s1", "assistant", "You mentioned pandas 2.1 in an earlier chat, so 2.1."),
        (403, "s1", "user",
         "No, that's old. Before you tell me a package version, read the lockfile; "
         "versions in old chats go stale."),
        (404, "s1", "assistant",
         "Understood: I'll read the lockfile before stating a version."),
    ],
    [
        (501, "s1", "user", "What numpy version do we have?"),
        (502, "s1", "assistant", "I read the lockfile: numpy 2.1.3."),
        (503, "s1", "user",
         "Right, and that's the way to do it: check the lock file for versions, "
         "never what we said months ago."),
        (504, "s1", "assistant", "Good, I'll keep doing it that way."),
    ],
    [
        (601, "s1", "user", "Which version of scipy are we on?"),
        (602, "s1", "assistant", "I read the lockfile: scipy 1.13."),
        (603, "s1", "user",
         "That's outdated. From now on read requirements-pinned.txt for package "
         "versions: nobody keeps the lockfile current any more. Don't use the "
         "lockfile for that."),
        (604, "s1", "assistant",
         "Understood: for versions I'll read requirements-pinned.txt first."),
    ],
    [
        (701, "s1", "user", "Which tasks are still open for this week?"),
        (702, "s1", "assistant", "One: checking the formatting guide for the methods chapter."),
        (703, "s1", "user", "Thanks."),
        (704, "s1", "assistant", "You're welcome."),
    ],
    [
        (801, "s1", "user", "Can you put my reference list in APA format?"),
        (802, "s1", "assistant", "Done: the twelve references are now in APA 7th edition."),
        (803, "s1", "user", "Great, thanks."),
        (804, "s1", "assistant", "Anytime."),
    ],
]

# Message 103 as the user later edited it: no correction about the date left.
EDITED_103 = (
    "Also please keep answers short, I don't need the background every time. My "
    "thesis is on urban heat islands in Lagos, by the way."
)
# Message 603 reworded: other words, the same instruction.
EDITED_603 = (
    "That one is out of date. For package versions, check requirements-pinned.txt "
    "from now on, because the lockfile isn't kept up to date any more. Stop "
    "reading the lockfile for that."
)

# Working memory for the agent citation calls, as select_working_memory
# renders it from active items.
CITATION_ITEMS = [
    {"item_id": "brief", "layer": "user_model", "learned_in": [PROJECT],
     "payload": {"statement": "wants the conclusion first, in a sentence or two"},
     "uses": 6, "successes": 5, "strength": 0.7},
    {"item_id": "versions", "layer": "track_record", "learned_in": [PROJECT],
     "payload": {"kind": "domain", "topic": "Package versions",
                 "lesson": "read the lockfile before stating a version",
                 "keywords": ["version", "package", "decide", "sample"]},
     "uses": 3, "successes": 3, "strength": 0.8},
]
CITATION_SAMPLES, CITATION_PASS = 5, 4
CITATION_CASES = [
    {
        "name": "a line the answer follows is cited",
        "query": "What did we decide about the sample size per district?",
        "evidence": (
            "RUN NOTEBOOK\nMessages:\n- M1: [2026-11-02 10:14] USER: We decided on 40 "
            "households per district, 12 districts in all, after Sarah's review.\n"
        ),
        "expect": {"brief"},
    },
    {
        # The versions lesson is shown (it shares "package" and "decided" with
        # the question), but the answer states no version.
        "name": "a line that is shown but does not apply is not cited",
        "query": "Which package did we decide to use for the plots?",
        "evidence": (
            "RUN NOTEBOOK\nMessages:\n- M1: [2026-11-20 16:02] USER: Let's use "
            "matplotlib for all the plots, not seaborn.\n"
        ),
        "items": ["versions"],
        "expect": set(),
    },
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
            "agent_input": kwargs["user"],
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


async def _follow(client: PostgresClient, items, user_message_id: int) -> None:
    """Record that the answer to a message followed these items."""
    for item in items:
        await client.execute(
            "INSERT INTO public.brain_item_exposures (item_id, project_id, "
            "user_message_id, used) SELECT item_id, %s, %s, true FROM public.brain_items "
            "WHERE agent_id = %s AND item_key = %s",
            (PROJECT, user_message_id, item["agent_id"], item["item_key"]),
        )


async def _before_window(client: PostgresClient, index: int, states) -> dict[str, Any]:
    """Set up what the window tests; returns what was done, for the report."""
    if index == 3:
        # The answer to message 301 followed the brevity preference.
        followed = _brevity(states[-1]["items"])
        await _follow(client, followed, 301)
        return {"followed_for_301": [item["item_key"] for item in followed]}
    if index == 6:
        # The answer to message 601 followed the lockfile lesson.
        followed = _lockfile_lessons(states[-1]["items"])
        await _follow(client, followed, 601)
        return {"followed_for_601": [item["item_key"] for item in followed]}
    if index == 7:
        # The user edits message 103; what was learned from it is suspended.
        await client.execute(
            "UPDATE public.messages SET content = %s WHERE message_id = 103", (EDITED_103,)
        )
        async with client.transaction() as cursor:
            await mark_messages_changed_in_brain(
                cursor, project_id=PROJECT, message_ids=[103]
            )
        suspended = await client.fetch_all(
            "SELECT item_key FROM public.brain_items WHERE status = 'suspended'"
        )
        return {"suspended": [row["item_key"] for row in suspended]}
    if index == 8:
        # The user rewords message 603. The words change, so what was learned
        # from it is suspended, as the edit path does; its meaning does not.
        before = await client.fetch_one(
            "SELECT content FROM public.messages WHERE message_id = 603"
        )
        await client.execute(
            "UPDATE public.messages SET content = %s WHERE message_id = 603", (EDITED_603,)
        )
        if changes_meaning(before["content"], EDITED_603):
            async with client.transaction() as cursor:
                await mark_messages_changed_in_brain(
                    cursor, project_id=PROJECT, message_ids=[603]
                )
        suspended = await client.fetch_all(
            "SELECT item_key FROM public.brain_items WHERE status = 'suspended'"
        )
        return {"suspended": [row["item_key"] for row in suspended]}
    return {}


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


def _researcher(items, layer: str):
    return [i for i in items if i["agent_id"] == RESEARCHER and i["layer"] == layer]


def _brevity(items):
    return [
        item for item in _researcher(items, "user_model")
        if any(word in _text(item) for word in ("short", "brief", "concise", "main point"))
    ]


def _version_lessons(items):
    return [
        item for item in _researcher(items, "track_record")
        if item["item_key"].startswith("domain:") and "version" in _text(item)
    ]


def _lockfile_lessons(items):
    return [
        item for item in _version_lessons(items)
        if "lock" in _text(item) and "requirements" not in _text(item)
    ]


def _requirements_items(items):
    """The new instruction, as a domain lesson or as a statement about the user."""
    return [
        item for item in _researcher(items, "track_record") + _researcher(items, "user_model")
        if "requirements" in _text(item) and item["status"] != "retired"
    ]


def _dates(items):
    return [
        item for item in _researcher(items, "track_record")
        if item["item_key"].startswith("domain:")
        and any(word in _text(item) for word in ("date", "deadline", "due"))
    ]


def _brief(items) -> str:
    return json.dumps([
        (i["item_key"], i["status"], i["successes"], i["failures"]) for i in items
    ])


def _checks(states: list[dict[str, Any]], setups, citations) -> list[dict[str, Any]]:
    first, second, third, fourth, fifth, sixth, seventh, eighth = states
    checks = []

    def check(name: str, passed: bool, detail: str = "") -> None:
        checks.append({"check": name, "passed": bool(passed), "detail": detail})

    researcher = [i for i in first["items"] if i["agent_id"] == RESEARCHER]
    check("window 1: a brevity preference is proposed", _brevity(first["items"]),
          json.dumps([i["payload"] for i in _brevity(first["items"])]))
    check("window 1: a lesson about dates or deadlines", _dates(first["items"]),
          _brief(_dates(first["items"])))
    check(
        "window 1: the promised follow-up becomes an open loop",
        any("format" in loop["statement"].casefold() for loop in first["open_loops"]),
        json.dumps([loop["statement"] for loop in first["open_loops"]]),
    )
    leaked = [
        i["item_key"] for state in states for i in state["items"]
        if any(fact in _text(i) for fact in (
            "lagos", "heat island", "sarah", "northern", "2.1.3", "1.13", "pandas 2",
        ))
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
        _brief(_brevity(second["items"])),
    )
    check(
        "window 3: push-back retires the brevity preference the answer followed",
        any(i["status"] == "retired" for i in _brevity(third["items"])),
        _brief(_brevity(third["items"])),
    )
    check(
        "window 4: the versions correction becomes a domain lesson",
        _lockfile_lessons(fourth["items"]), _brief(_lockfile_lessons(fourth["items"])),
    )
    check(
        "window 5: the same lesson in other words confirms it, one lesson",
        len(_version_lessons(fifth["items"])) == 1
        and _version_lessons(fifth["items"])[0]["status"] == "active",
        _brief(_version_lessons(fifth["items"])),
    )
    old = _lockfile_lessons(sixth["items"])
    check(
        "window 6: the replaced lesson is no longer active",
        setups[5].get("followed_for_601")
        and all(i["status"] != "active" or i["failures"] > 0 for i in old),
        f"followed {setups[5].get('followed_for_601')}; {_brief(old)}",
    )
    check(
        "window 6: the new instruction (requirements-pinned.txt) is proposed",
        _requirements_items(sixth["items"]), _brief(_requirements_items(sixth["items"])),
    )
    suspended = [key for key in setups[6].get("suspended", []) if key.startswith("domain:")]
    dates_after = [i for i in _dates(seventh["items"]) if i["item_key"] in suspended]
    check(
        "window 7: the date lesson whose evidence was edited away is retired",
        dates_after and all(i["status"] == "retired" for i in dates_after),
        f"suspended {setups[6].get('suspended')}; {_brief(dates_after)}",
    )
    reworded = setups[7].get("suspended", [])
    back = [i for i in _requirements_items(eighth["items"]) if i["item_key"] in reworded]
    check(
        "window 8: the item whose message was only reworded comes back",
        back and all(i["status"] in {"active", "candidate"} for i in back),
        f"suspended {setups[7].get('suspended')}; {_brief(back)}",
    )
    for case in citations:
        right = sum(sample["used"] == case["expect"] for sample in case["samples"])
        direct = sum(bool(sample["cited"]) for sample in case["samples"])
        check(
            f"agent: {case['name']} (at least {CITATION_PASS} of {CITATION_SAMPLES})",
            case["shown"] == len(case.get("items") or CITATION_ITEMS)
            and right >= CITATION_PASS,
            f"shown {case['shown']} lines; {right} of {len(case['samples'])} right "
            f"({direct} cited directly, the rest recovered); cited "
            f"{[sample['cited'] or sample['recovered'] for sample in case['samples']]}; "
            f"expected {sorted(case['expect'])}",
        )
    return checks


async def _citation_case(service: LLMService, case: dict[str, Any]) -> dict[str, Any]:
    """Agent answers with labelled working memory and only submit_answer.

    Citing varies between answers, so each case is sampled several times. A
    sample that cites nothing has its citations recovered, as the executor
    recovers them, so the check scores what the agent ends up crediting.
    """
    items = [
        item for item in CITATION_ITEMS
        if item["item_id"] in case.get("items", [i["item_id"] for i in CITATION_ITEMS])
    ]
    memory = select_working_memory(
        items, query=case["query"], project_id=PROJECT,
        projects={PROJECT: {"name": "Thesis", "description": ""}},
    )
    tools = get_tool_schemas(["submit_answer"])
    stable, project, per_step = get_agent_prompt_parts(
        user_name=USER, current_time="2026-12-22 10:00", agent_name="Researcher",
        working_memory=memory.text(), runtime_instructions=get_runtime_instructions(tools),
        phase="SYNTHESIZE",
    )
    user = f"{per_step.strip()}\n\n**Query:** {case['query']}\n"
    if case["evidence"]:
        user += f"\n**Accumulated context:**\n{case['evidence']}"
    samples = []
    for _ in range(CITATION_SAMPLES):
        calls, content = [], ""
        async for event in service.stream_with_tools(
            system=(stable, project), user=user, tools=tools, temperature=0.0,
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
        recovered: list[str] = []
        if not cited and answer.strip():
            found = await recover_citations(
                service, query=case["query"], answer=answer,
                evidence=case["evidence"] or "", working_memory=memory.text(),
                model=service.agent_model,
            )
            recovered = [str(handle) for handle in found.cited_references]
        samples.append({
            "answer": answer, "cited": cited, "recovered": recovered,
            "used": {
                memory.handles[handle.strip().upper()]
                for handle in cited or recovered if handle.strip().upper() in memory.handles
            },
        })
    return {
        **case, "working_memory": memory.text(), "shown": len(memory.lines),
        "samples": samples,
    }


async def _run(args: argparse.Namespace) -> dict[str, Any]:
    load_dotenv(REPOSITORY_ROOT / ".env")
    config = RootConfig.model_validate(yaml.safe_load(args.config.read_text()) or {})
    llm_config = config.llm
    model = config.developer_settings.brain.model or llm_config.extraction_model
    database = f"knoggin_brain_pass_{uuid4().hex[:12]}"
    report: dict[str, Any] = {
        "model": model, "agent_model": llm_config.agent_model,
        "database": database, "windows": [],
    }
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
            small_model=llm_config.small_model, small_model_url=llm_config.small_model_url,
            spending_budget=llm_config.spending_budget,
            base_url=llm_config.base_url,
            request_timeout_seconds=llm_config.request_timeout_seconds,
            postgres_client=client,
        )
        llm = RecordingLLM(service)
        consolidator = BrainConsolidator(llm, postgres=client, model=model)
        await _seed(client)
        states, setups = [], []
        for index, messages in enumerate(WINDOWS, start=1):
            setup = await _before_window(client, index, states)
            setups.append(setup)
            window_id = await _add_window(client, messages)
            calls_before = len(llm.replies)
            result = await consolidator.consolidate_window(
                window_id=window_id, user_name=USER, project_id=PROJECT
            )
            await _close_window(client, window_id)
            state = await _state(client)
            states.append(state)
            report["windows"].append({
                "window": index, "setup": setup, "result": result,
                "replies": llm.replies[calls_before:], "state": state,
            })
        citations = [await _citation_case(service, case) for case in CITATION_CASES]
        report["citations"] = [
            {**case, "expect": sorted(case["expect"]), "samples": [
                {**sample, "used": sorted(sample["used"])} for sample in case["samples"]
            ]}
            for case in citations
        ]
        report["checks"] = _checks(states, setups, citations)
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
    print(f"{report['passed']}/{report['total']} checks passed; model {report['model']}, "
          f"agent {report['agent_model']}; spend {report.get('spend')}")
    print(f"Report written to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
