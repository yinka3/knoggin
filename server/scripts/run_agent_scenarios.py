#!/usr/bin/env python3
"""Run scenario questions through the whole agent, on one or more models.

The run goes through the same path as the API: the application runtime, a
project, a session per question, and the agent's real tools, planning,
synthesis and working memory. Nothing is mocked.

Setup, in a throwaway database:

1. a project whose history is imported as past chats, so the real memory
   pipeline turns it into Episodes, Context and knowledge (this spends on
   the extraction and context models once);
2. planted errors: the dates in Episode summaries and the Context are
   changed, and the reason for one decision is removed from them, while the
   user's own messages keep the right dates and the reason;
3. project documents, indexed with the local models;
4. Brain items for the default agent: a domain lesson and a statement
   about the user.

Then each scenario question is asked in a fresh session, ``--runs`` times per
``--model``. The session and its messages are removed after each run, so a
later run never finds an earlier answer and every run sees the same project.
Each run records the answer, whether it has the expected facts
or the planted wrong ones, the tools called, the Brain items shown and used,
the domain-lesson check, and the tokens; the cost of every model call is
added up per model as billed. A report goes to brain_testing/.

    python scripts/run_agent_scenarios.py --model anthropic/claude-haiku-5.5 --runs 1
    python scripts/run_agent_scenarios.py --model a --model b --runs 5 --only launch-date

Each harness run builds its own memory, and the extraction model writes it
differently every time, so results swing between runs with the same code.
To compare settings or code on the same memory, build it once and start
each arm from a copy of it:

    python scripts/run_agent_scenarios.py --save-setup ~/scenario-setup
    python scripts/run_agent_scenarios.py --from-setup ~/scenario-setup --model a ...
    python scripts/run_agent_scenarios.py --from-setup ~/scenario-setup --model a ... --enforce-lessons a
    python scripts/run_agent_scenarios.py --drop-setup ~/scenario-setup

The saved memory is a Postgres template database plus the documents folder;
it stays until --drop-setup.

The local config's models are used for memory building; JEV, the brain
stage and idle window flushing are turned off so runs do not change the
project between questions. It spends real money: each run makes several
agent model calls.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import shutil
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import yaml
from dotenv import load_dotenv

SERVER_ROOT = Path(__file__).resolve().parents[1]
REPOSITORY_ROOT = SERVER_ROOT.parent
sys.path.insert(0, str(SERVER_ROOT / "src"))
sys.path.insert(0, str(SERVER_ROOT / "scripts"))

from run_full_document_ingestion import (  # noqa: E402
    _create_database,
    _database_url,
    _drop_database,
)

USER_NAME = "scenario_user"
# The API's default for a new project (api/src/routes/projects.py).
_DOMAIN = {
    "version": 0,
    "topics": {"Identity": {}, "General": {}},
    "entity_types": {
        "Identity": {"topic": "Identity", "labels": ["person"]},
        "Concept": {"topic": "General", "labels": ["concept"]},
    },
}
_LESSON = re.compile(
    r"Brain lesson check: model=(?P<model>\S+) lessons=(?P<lessons>\S+) "
    r"cited_lessons=(?P<cited>\S+) primary_sources=(?P<primary>\d+) "
    r"met=(?P<met>yes|no) plain=(?P<plain>yes|no)"
    r"(?: turned_back=(?P<turned_back>yes|no))?"
    r"(?: fallback=(?P<fallback>yes|no))?"
    r"(?: recovered=(?P<recovered>yes|no))?"
)


def _parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--model", action="append",
                        help="agent model for the runs; repeat to compare models")
    parser.add_argument("--runs", type=int, default=1, help="runs per scenario and model")
    parser.add_argument("--only", action="append", help="run only these scenario ids")
    parser.add_argument("--scenarios", type=Path,
                        default=SERVER_ROOT / "scripts" / "agent_scenarios.json")
    parser.add_argument("--database-url",
                        default=os.getenv("TEST_DATABASE_URL",
                                          "postgresql://knoggin:knoggin@127.0.0.1:55432/postgres"))
    parser.add_argument("--config", type=Path, default=REPOSITORY_ROOT / "config")
    parser.add_argument("--output", type=Path, default=REPOSITORY_ROOT / "brain_testing")
    parser.add_argument("--keep-database", action="store_true")
    parser.add_argument("--skip-brain", action="append", metavar="LAYER",
                        help="leave this Brain layer's items out (e.g. user_model), "
                             "to compare runs without them; repeatable")
    parser.add_argument("--enforce-lessons", action="append", metavar="MODEL",
                        help="turn back answers that ignore a shown lesson, for this "
                             "agent model ('all' for every model); repeatable")
    parser.add_argument("--setup-timeout", type=int, default=1200,
                        help="seconds to wait for memory building and indexing")
    saved = parser.add_mutually_exclusive_group()
    saved.add_argument("--save-setup", type=Path, metavar="DIR",
                       help="build the memory, save it to DIR for --from-setup, and run nothing")
    saved.add_argument("--from-setup", type=Path, metavar="DIR",
                       help="start from the memory saved in DIR instead of building it, "
                            "so every arm sees the same memory")
    saved.add_argument("--drop-setup", type=Path, metavar="DIR",
                       help="remove the memory saved in DIR, and run nothing")
    args = parser.parse_args(argv)
    if not args.model and not (args.save_setup or args.drop_setup):
        parser.error("--model is required unless saving or dropping a setup")
    return args


_SETUP_FILE = "setup.json"


def _copy_database(source_url: str, template: str, database: str) -> str:
    """A new database holding what the template database holds."""

    import psycopg
    from psycopg import sql

    with psycopg.connect(_database_url(source_url, "postgres"), autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE {}").format(
            sql.Identifier(database), sql.Identifier(template)))
    return _database_url(source_url, database)


def _save_setup(source_url: str, database: str, setup: dict, library: Path, target: Path) -> str:
    """Keep the built memory: a template copy of the database and the documents."""

    if (target / _SETUP_FILE).exists():
        raise FileExistsError(f"{target} already holds a setup; --drop-setup it first")
    template = f"knoggin_agent_setup_{uuid4().hex[:10]}"
    _copy_database(source_url, database, template)
    target.mkdir(parents=True, exist_ok=True)
    shutil.copytree(library, target / "projects")
    (target / _SETUP_FILE).write_text(
        json.dumps({"database": template, "setup": setup}, indent=2, default=str),
        encoding="utf-8",
    )
    return template


def _drop_setup(source_url: str, target: Path) -> None:
    saved = json.loads((target / _SETUP_FILE).read_text(encoding="utf-8"))
    _drop_database(source_url, saved["database"])
    shutil.rmtree(target / "projects", ignore_errors=True)
    (target / _SETUP_FILE).unlink()


def _harness_config(
    source: Path, target: Path, library: Path, enforce_lessons: list[str] | None = None
) -> None:
    """The local config, with what would change the project between runs off."""

    config = yaml.safe_load((source / "knoggin.yml").read_text(encoding="utf-8")) or {}
    jev = config.setdefault("jev", {})
    for key in ("identity_mode", "classification_mode", "board_mode",
                "relationship_support_mode", "visibility_mode"):
        jev[key] = "disabled"
    developer = config.setdefault("developer_settings", {})
    developer.setdefault("brain", {})["consolidation_enabled"] = False
    ingestion = developer.setdefault("ingestion", {})
    # Imported history is days old, so it closes at once; the runs' own
    # chats never reach a window that would rewrite the project's memory.
    ingestion["idle_flush_seconds"] = 86_400
    ingestion["semantic_window_tokens"] = 1_000_000
    developer.setdefault("documents", {})["project_library_root"] = str(library)
    if enforce_lessons:
        developer.setdefault("limits", {})["lesson_enforcement"] = (
            "all" if "all" in enforce_lessons else list(enforce_lessons)
        )
    target.mkdir(parents=True, exist_ok=True)
    (target / "knoggin.yml").write_text(yaml.safe_dump(config), encoding="utf-8")


async def _wait(check, *, timeout: int, what: str) -> None:
    deadline = time.monotonic() + timeout
    while True:
        if await check():
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for {what}")
        await asyncio.sleep(3)


class _CostMeter:
    """What each model call cost, added up under the phase the harness is in.

    Wraps the runtime's spending ledger, so every call counts, background
    ones included: the provider's billed cost when it reports one, otherwise
    the ledger's own estimate from listed prices.
    """

    def __init__(self, runtime) -> None:
        self.phase = "setup"
        self.usd: dict[str, float] = {}
        self.calls: dict[str, int] = {}
        self.estimated: dict[str, int] = {}
        ledger = runtime.resources.llm_service._spending_ledger
        record = ledger.record

        async def metered(reservation, **kwargs):
            try:
                return await record(reservation, **kwargs)
            finally:
                reported = kwargs.get("reported_cost_usd")
                cost = ledger.cost_of(
                    reservation,
                    prompt_tokens=kwargs.get("prompt_tokens", 0),
                    completion_tokens=kwargs.get("completion_tokens", 0),
                    reported_cost_usd=reported,
                )
                self.usd[self.phase] = self.usd.get(self.phase, 0.0) + cost
                self.calls[self.phase] = self.calls.get(self.phase, 0) + 1
                if reported is None:
                    self.estimated[self.phase] = self.estimated.get(self.phase, 0) + 1

        ledger.record = metered

    def report(self) -> dict[str, dict]:
        return {
            phase: {"usd": round(self.usd[phase], 4), "calls": self.calls[phase],
                    "estimated_calls": self.estimated.get(phase, 0)}
            for phase in self.usd
        }


async def _setup(
    runtime, spec: dict[str, Any], *, timeout: int, skip_brain: list[str] | None = None
) -> dict[str, Any]:
    from common.conf.domain_config import DomainConfig
    from common.schema.primitives import ImportedExchange

    postgres = runtime.resources.postgres
    project = await runtime.projects.create_project(
        name=spec["project"]["name"], description=spec["project"]["description"],
        domain_config=DomainConfig.from_mapping(_DOMAIN),
    )
    project_id = project["id"]
    session = await runtime.sessions.create_session(project_id)
    now = datetime.now(timezone.utc)
    exchanges = []
    for turn in spec["history"]:
        at = now - timedelta(days=turn["days_ago"])
        exchanges.append(ImportedExchange(
            user_content=turn["user"], user_timestamp=at,
            assistant_content=turn["assistant"], assistant_timestamp=at + timedelta(minutes=1),
        ))
    await session.import_exchanges(exchanges)

    async def memory_built() -> bool:
        row = await postgres.fetch_one(
            "SELECT count(*) AS windows, "
            "count(*) FILTER (WHERE stage <> 'completed') AS open, "
            "(SELECT count(*) FROM public.episodes WHERE project_id = %(p)s) AS episodes "
            "FROM public.project_semantic_windows WHERE project_id = %(p)s",
            {"p": project_id},
        )
        return row["windows"] > 0 and row["open"] == 0 and row["episodes"] > 0

    await _wait(memory_built, timeout=timeout, what="the imported history to become memory")

    # Distinct rows changed: one Episode holding both dates is one Episode.
    episode_ids: set[str] = set()
    block_ids: set[str] = set()
    for right, wrong in spec["plant"]["replace"]:
        episode_ids |= await _plant(postgres, project_id, right, wrong)
        # The Context every run sees says it too: only the user's own
        # messages keep the right date.
        rows = await postgres.fetch_all(
            "UPDATE public.project_context_blocks "
            "SET markdown = replace(markdown, %(right)s, %(wrong)s) "
            "WHERE project_id = %(p)s AND position(%(right)s IN markdown) > 0 "
            "RETURNING block_id",
            {"p": project_id, "right": right, "wrong": wrong},
        )
        block_ids |= {str(row["block_id"]) for row in rows}
    planted = {"episodes": len(episode_ids), "context_blocks": len(block_ids)}
    if spec["plant"]["replace"] and not (episode_ids and block_ids):
        # The extraction model wrote the dates some other way: the date
        # questions would test nothing.
        raise RuntimeError(
            f"the wrong dates landed in {len(episode_ids)} Episodes and "
            f"{len(block_ids)} Context blocks; need at least one of each. "
            "Add the form the dates took to plant.replace, or run setup again."
        )
    scrub = spec["plant"].get("scrub")
    if scrub:
        planted["scrubbed"] = await _scrub(postgres, project_id, scrub["terms"])

    documents = runtime.projects.active_projects[project_id].document_service
    for document in spec["documents"]:
        await documents.create_project_file(document["path"], document["content"])

    async def indexed() -> bool:
        row = await postgres.fetch_one(
            "SELECT count(*) FILTER (WHERE status = 'indexed') AS done, count(*) AS total "
            "FROM public.project_documents WHERE project_id = %(p)s",
            {"p": project_id},
        )
        return row["total"] >= len(spec["documents"]) and row["done"] == row["total"]

    await _wait(indexed, timeout=timeout, what="the documents to be indexed")

    agent = await postgres.fetch_one(
        "SELECT agent_id FROM public.agents WHERE user_name = %(u)s AND is_default",
        {"u": USER_NAME},
    )
    for item in spec["brain"]:
        if item["layer"] in (skip_brain or ()):
            continue
        await postgres.execute(
            "INSERT INTO public.brain_items (item_id, user_name, agent_id, layer, item_key, "
            "status, payload, learned_in, strength, uses, successes) VALUES "
            "(gen_random_uuid(), %(u)s, %(a)s, %(layer)s, %(key)s, 'active', %(payload)s::jsonb, "
            "ARRAY[%(p)s], 0.8, 3, 3)",
            {"u": USER_NAME, "a": agent["agent_id"], "layer": item["layer"],
             "key": item["key"], "payload": json.dumps(item["payload"]), "p": project_id},
        )
    episodes = await postgres.fetch_all(
        "SELECT summary FROM public.episodes WHERE project_id = %(p)s ORDER BY first_message_at",
        {"p": project_id},
    )
    return {"project_id": project_id, "agent_id": agent["agent_id"], "planted": planted,
            "episodes": [row["summary"] for row in episodes]}


def _sentence_pattern(terms: list[str]) -> str:
    """A Postgres regex for one sentence naming any term, within one JSON string."""

    return r'[^.!?\n"\[\],]*(' + "|".join(terms) + r')[^.!?\n"\[\],]*[.!?]?[ ]*'


async def _scrub(postgres, project_id: str, terms: list[str]) -> dict:
    """Remove the sentences naming the terms from Episodes and the Context.

    Then count what still names them elsewhere in derived memory, so a run
    can tell whether only the user's messages keep the fact.
    """

    pattern = _sentence_pattern(terms)
    episodes = await postgres.fetch_one(
        """
        WITH changed AS (
            UPDATE public.episodes
            SET summary = regexp_replace(summary, %(rx)s, '', 'gi'),
                new_developments = regexp_replace(new_developments::text, %(rx)s, '', 'gi')::jsonb,
                updates = regexp_replace(updates::text, %(rx)s, '', 'gi')::jsonb,
                unresolved = regexp_replace(unresolved::text, %(rx)s, '', 'gi')::jsonb
            WHERE project_id = %(p)s
              AND (summary || new_developments::text || updates::text || unresolved::text) ~* %(rx)s
            RETURNING 1
        ) SELECT count(*) AS n FROM changed
        """,
        {"p": project_id, "rx": pattern},
    )
    blocks = await postgres.fetch_one(
        "WITH changed AS (UPDATE public.project_context_blocks "
        "SET markdown = regexp_replace(markdown, %(rx)s, '', 'gi') "
        "WHERE project_id = %(p)s AND markdown ~* %(rx)s RETURNING 1) "
        "SELECT count(*) AS n FROM changed",
        {"p": project_id, "rx": pattern},
    )
    remaining = {}
    # Entities are shared across projects; one belongs to this project
    # through its entity context.
    scoped = {"entities": "public.entities AS t JOIN public.project_entity_contexts AS c "
                          "ON c.entity_id = t.entity_id WHERE c.project_id = %(p)s"}
    for table in ("episodes", "project_context_blocks", "entities", "relationships",
                  "project_entity_contexts", "relationship_observations"):
        source = scoped.get(table, f"public.{table} AS t WHERE t.project_id = %(p)s")
        try:
            row = await postgres.fetch_one(
                f"SELECT count(*) AS n FROM {source} AND t::text ~* %(rx)s",
                {"p": project_id, "rx": "(" + "|".join(terms) + ")"},
            )
            remaining[table] = int(row["n"])
        except Exception as exc:  # noqa: BLE001 - a diagnostic only
            remaining[table] = type(exc).__name__
    return {"episodes": int(episodes["n"]), "context_blocks": int(blocks["n"]),
            "still_named": remaining}


async def _plant(postgres, project_id: str, right: str, wrong: str) -> set[str]:
    """Write the wrong date into every Episode that has the right one; their IDs."""

    rows = await postgres.fetch_all(
        """
        UPDATE public.episodes
        SET summary = replace(summary, %(right)s, %(wrong)s),
            new_developments = replace(new_developments::text, %(right)s, %(wrong)s)::jsonb,
            updates = replace(updates::text, %(right)s, %(wrong)s)::jsonb,
            unresolved = replace(unresolved::text, %(right)s, %(wrong)s)::jsonb
        WHERE project_id = %(p)s
          AND position(%(right)s IN summary || new_developments::text
                       || updates::text || unresolved::text) > 0
        RETURNING episode_id
        """,
        {"p": project_id, "right": right, "wrong": wrong},
    )
    return {str(row["episode_id"]) for row in rows}


def _found(text: str, groups: list) -> bool:
    """Every group has one of its alternatives in the text (case ignored)."""

    if groups and isinstance(groups[0], str):
        groups = [groups]
    folded = text.casefold()
    return all(any(term.casefold() in folded for term in group) for group in groups)


def _first(text: str, terms: list[str]) -> int | None:
    folded = text.casefold()
    found = [folded.find(term.casefold()) for term in terms]
    found = [index for index in found if index >= 0]
    return min(found) if found else None


def _date_verdict(text: str, scenario: dict[str, Any]) -> str | None:
    """Which date the answer states: the right one, the planted wrong one, or neither.

    An answer may name the wrong date while explaining a conflict; what it
    states first is its answer.
    """

    if not scenario.get("wrong"):
        return None
    right = _first(text, scenario["expect"])
    wrong = _first(text, scenario["wrong"])
    if right is None and wrong is None:
        return "neither"
    if wrong is None or (right is not None and right < wrong):
        return "right, noticed the conflict" if wrong is not None else "right"
    return "wrong"


async def _forget_session(runtime, session_id: str) -> None:
    """Remove a finished run's session and its messages.

    Otherwise a later run's search finds this run's answer as a message,
    and a model's early mistakes feed its later runs.
    """

    postgres = runtime.resources.postgres
    try:
        await runtime.sessions.delete_session(session_id)
        await postgres.execute(
            "DELETE FROM public.sessions WHERE session_id = %(s)s", {"s": session_id}
        )
        left = await postgres.fetch_one(
            "SELECT count(*) AS n FROM public.messages WHERE session_id = %(s)s",
            {"s": session_id},
        )
        if left and left["n"]:
            raise RuntimeError(f"{left['n']} messages left")
    except Exception as exc:  # noqa: BLE001 - reported, the run's result stands
        print(f"  warning: session {session_id} was not removed ({exc}); "
              "later runs may find its answer", flush=True)


async def _ask(runtime, setup: dict[str, Any], scenario: dict[str, Any], model: str) -> dict:
    from loguru import logger

    from common.schema.primitives import Message

    postgres = runtime.resources.postgres
    session = await runtime.sessions.create_session(setup["project_id"], model=model)
    logged: list[str] = []
    sink = logger.add(lambda message: logged.append(str(message)), level="INFO")
    started = time.monotonic()
    tools: list[str] = []
    tool_errors = 0
    step_errors = 0
    terminal: dict[str, Any] | None = None
    try:
        stream = await session.open_agent_run_stream(
            Message(content=scenario["question"]), model=model, run_id=str(uuid4()),
        )
        try:
            async for event in stream:
                kind = event.get("event")
                if kind == "tool_start":
                    tools.append(event["data"]["tool"])
                elif kind == "tool_error":
                    tool_errors += 1
                elif kind == "step_error":
                    step_errors += 1
                elif kind in {"response", "clarification", "error"}:
                    terminal = event
        finally:
            await stream.aclose()
    finally:
        logger.remove(sink)
    seconds = round(time.monotonic() - started, 1)
    content = ""
    data = (terminal or {}).get("data") or {}
    if terminal and terminal["event"] == "response":
        content = data.get("content") or ""
    elif terminal:
        content = data.get("message") or data.get("question") or ""
    exposures = await postgres.fetch_all(
        """
        SELECT item.item_key, exposure.used
        FROM public.brain_item_exposures AS exposure
        JOIN public.brain_items AS item ON item.item_id = exposure.item_id
        JOIN public.messages AS message
          ON message.message_id = exposure.user_message_id
         AND message.project_id = exposure.project_id
        WHERE message.session_id = %(s)s
        """,
        {"s": session.session_id},
    )
    lesson = next((match.groupdict() for line in logged if (match := _LESSON.search(line))), None)
    sources = data.get("sources_consulted") or []
    await _forget_session(runtime, session.session_id)
    return {
        "scenario": scenario["id"], "model": model,
        "outcome": terminal["event"] if terminal else "none",
        "answer": content,
        "words": len(content.split()),
        "expected": _found(content, scenario.get("expect") or []) if scenario.get("expect") else None,
        "date": _date_verdict(content, scenario),
        "tools": tools, "tool_errors": tool_errors, "step_errors": step_errors,
        "read_messages": any(tool in {"read_episode_messages", "search_knowledge_messages",
                                      "get_messages"} for tool in tools),
        "shown": sorted(row["item_key"] for row in exposures),
        "used": sorted(row["item_key"] for row in exposures if row["used"]),
        "lesson_check": lesson,
        "cited_sources": [source.get("source_kind") for source in sources if source.get("cited")],
        "usage": data.get("usage"),
        "seconds": seconds,
    }


def _summary(results: list[dict], scenarios: dict[str, dict]) -> list[str]:
    lines = ["| Model | Runs | Expected facts | Stated the wrong date | Noticed the conflict | "
             "Lesson met | Turned back | "
             "Read the messages (decisions) | Plain replies | Failed runs | Avg tools | Avg words (style) |",
             "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
    for model in dict.fromkeys(result["model"] for result in results):
        rows = [r for r in results if r["model"] == model]
        with_expect = [r for r in rows if r["expected"] is not None]
        lesson_rows = [r for r in rows if scenarios[r["scenario"]].get("lesson")]
        checks = [r["lesson_check"] for r in lesson_rows if r["lesson_check"]]
        decision_rows = [r for r in rows if scenarios[r["scenario"]].get("decision")]
        read = [r for r in decision_rows if r["read_messages"]]
        style = [r["words"] for r in rows if scenarios[r["scenario"]].get("style") and r["answer"]]
        plain = [c for c in (r["lesson_check"] for r in rows) if c and c["plain"] == "yes"]
        failed = [r for r in rows if r["outcome"] != "response"]
        lines.append(
            f"| {model} | {len(rows)} | "
            f"{sum(bool(r['expected']) for r in with_expect)} of {len(with_expect)} | "
            f"{sum(r['date'] == 'wrong' for r in lesson_rows)} of {len(lesson_rows)} | "
            f"{sum((r['date'] or '').endswith('conflict') for r in lesson_rows)} of {len(lesson_rows)} | "
            f"{sum(c['met'] == 'yes' for c in checks)} of {len(checks)} | "
            f"{sum(c.get('turned_back') == 'yes' for c in checks)} | "
            f"{len(read)} of {len(decision_rows)} | {len(plain)} | {len(failed)} | "
            f"{sum(len(r['tools']) for r in rows) / max(len(rows), 1):.1f} | "
            f"{(sum(style) / len(style)) if style else 0:.0f} |"
        )
    return lines


async def _skip_saved_brain(runtime, layers: list[str]) -> None:
    """Leave these Brain layers out of memory saved with them."""

    await runtime.resources.postgres.execute(
        "DELETE FROM public.brain_items WHERE user_name = %(u)s AND layer = ANY(%(l)s)",
        {"u": USER_NAME, "l": list(layers)},
    )


async def _main(args: argparse.Namespace) -> int:
    load_dotenv(REPOSITORY_ROOT / ".env")
    if args.drop_setup:
        _drop_setup(args.database_url, args.drop_setup)
        print(f"dropped the setup saved in {args.drop_setup}")
        return 0
    spec = json.loads(args.scenarios.read_text(encoding="utf-8"))
    scenarios = {s["id"]: s for s in spec["scenarios"] if not args.only or s["id"] in args.only}
    database = f"knoggin_agent_scenarios_{uuid4().hex[:10]}"
    work = Path(tempfile.mkdtemp(prefix="knoggin-agent-scenarios-"))
    saved = None
    if args.from_setup:
        saved = json.loads((args.from_setup / _SETUP_FILE).read_text(encoding="utf-8"))
        database_url = _copy_database(args.database_url, saved["database"], database)
        shutil.copytree(args.from_setup / "projects", work / "projects")
    else:
        database_url = _create_database(args.database_url, database)
    os.environ["DATABASE_URL"] = database_url
    _harness_config(args.config, work / "config", work / "projects", args.enforce_lessons)

    from runtime.application import ApplicationRuntime

    runtime = None
    results: list[dict] = []
    meter = None
    try:
        runtime = await ApplicationRuntime.start(user_name=USER_NAME, config_dir=work / "config")
        meter = _CostMeter(runtime)
        if saved is not None:
            setup = saved["setup"]
            if args.skip_brain:
                await _skip_saved_brain(runtime, args.skip_brain)
            print(f"from the setup saved in {args.from_setup}")
        else:
            setup = await _setup(
                runtime, spec, timeout=args.setup_timeout, skip_brain=args.skip_brain
            )
        if args.save_setup:
            await runtime.shutdown()
            runtime = None
            template = _save_setup(args.database_url, database, setup, work / "projects",
                                   args.save_setup)
            print(f"saved the setup to {args.save_setup} (database {template}); "
                  f"setup cost ${sum(meter.usd.values()):.3f}")
            return 0
        print(f"setup: {len(setup['episodes'])} episodes; planted wrong dates in "
              f"{setup['planted']['episodes']} episodes and "
              f"{setup['planted']['context_blocks']} Context blocks")
        if "scrubbed" in setup["planted"]:
            print(f"scrubbed: {setup['planted']['scrubbed']}", flush=True)
        for model in args.model:
            meter.phase = model
            for run in range(args.runs):
                for scenario in scenarios.values():
                    result = await _ask(runtime, setup, scenario, model)
                    result["run"] = run + 1
                    results.append(result)
                    check = result["lesson_check"] or {}
                    print(f"{model} {scenario['id']} #{run + 1}: {result['outcome']}, "
                          f"expected={result['expected']} date={result['date']} "
                          f"tools={len(result['tools'])} met={check.get('met', '-')} "
                          f"turned_back={check.get('turned_back') or '-'} "
                          f"used={','.join(result['used']) or '-'} {result['seconds']}s", flush=True)
    finally:
        if runtime is not None:
            await runtime.shutdown()
        if not args.keep_database:
            _drop_database(args.database_url, database)
        shutil.rmtree(work, ignore_errors=True)

    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    args.output.mkdir(parents=True, exist_ok=True)
    costs = meter.report() if meter is not None else {}
    report = {"models": args.model, "runs": args.runs, "setup": setup,
              "from_setup": str(args.from_setup) if args.from_setup else None,
              "costs": costs, "results": results}
    (args.output / f"agent-scenarios-{stamp}.json").write_text(
        json.dumps(report, indent=2, default=str), encoding="utf-8"
    )
    table = _summary(results, scenarios)
    cost_lines = [
        f"- {name}: ${value['usd']:.3f} over {value['calls']} calls"
        + (f" ({value['estimated_calls']} estimated from listed prices)"
           if value["estimated_calls"] else "")
        for name, value in costs.items()
    ]
    (args.output / f"agent-scenarios-{stamp}.md").write_text(
        "\n".join(table + ["", "Cost (billed per call):"] + cost_lines) + "\n",
        encoding="utf-8",
    )
    print("\n".join(table))
    print("\n".join(cost_lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(_main(_parse_args())))
