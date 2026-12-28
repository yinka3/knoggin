"""Replay MEME scenarios through Knoggin and answer each checkpoint two ways.

For each scenario: import its sessions into a fresh project, one at a time at
their own dates, waiting for memory to settle after each. At each checkpoint
(before and after the facts change), answer every question by

- single: one read of memory (Project Context plus one Episode search with the
  found Episodes' source messages, raw message search as a fallback), given to
  MEME's own answer prompt; the paper's protocol, and
- agent: the full Knoggin agent, asked in a new session that is deleted after.

Runs the engine in-process so the test clock is shared with it.
"""

import argparse
import asyncio
import hashlib
import json
import logging
import os
import subprocess
import sys
import time
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml
from openai import AsyncOpenAI

from common.conf.domain_config import DomainConfig
from common.exceptions import StorageWriteError
from common.schema.primitives import Message
from common.utils.time_utils import reset_clock, set_test_clock
from core.knowledge.context.render import render_context_markdown
from infrastructure.schema_migrations import migrate
from runtime.application import ApplicationRuntime

from meme_dataset import Scenario, load_scenarios

logger = logging.getLogger("meme")

HERE = Path(__file__).resolve().parent
DEFAULT_DOMAIN = HERE / "domain.json"
REPO = Path(os.environ.get("KNOGGIN_REPO", HERE.parents[1]))

# MEME's agents/base.py UNIFIED_ANSWER_PROMPT, verbatim.
UNIFIED_ANSWER_PROMPT = """Answer the user's question based ONLY on the context provided below.
If the information is not in the context, say you don't have that information.
Answer with ONLY the value. Do not explain or add context.

Context:
{context}

Question: {question}"""

SINGLE_READ_SESSION = "meme-single-read"
TRACED_EVENTS = frozenset({"tool_start", "tool_end", "tool_error"})
IMPORT_ATTEMPTS = 3
PASSES = ("single", "agent")


class _ReplayClock:
    """A fixed date, running at real speed from when it is set."""

    def __init__(self, start: datetime) -> None:
        self._start = start
        self._started = time.monotonic()

    def now(self) -> datetime:
        return self._start + timedelta(seconds=time.monotonic() - self._started)


def _args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", type=Path, required=True, help="meme_filler32k.json")
    parser.add_argument("--out", type=Path, required=True, help="worker run directory")
    parser.add_argument("--episodes", help="comma-separated scenario IDs, e.g. pl_001,sw_004")
    parser.add_argument("--limit", type=int, help="stop after this many scenarios")
    parser.add_argument("--model", default="anthropic/claude-haiku-5.5",
                        help="every Knoggin role and both answer passes")
    parser.add_argument("--passes", default="single,agent")
    parser.add_argument("--budget-usd", type=float, default=10.0,
                        help="Knoggin's LLM spending ceiling for this worker")
    parser.add_argument("--settle-timeout", type=float, default=1200.0,
                        help="seconds to wait for one session's memory")
    parser.add_argument("--domain", type=Path, default=DEFAULT_DOMAIN)
    parser.add_argument("--user-name", default="meme-benchmark")
    parser.add_argument("--no-jev", action="store_true")
    return parser.parse_args()


def _config(args) -> dict:
    model = args.model
    config = {
        # Session dates are UTC; another zone would move them across days.
        "timezone": "UTC",
        "llm": {
            "agent_model": model,
            "extraction_model": model,
            "merge_model": model,
            "spending_budget": {"limit_usd": args.budget_usd},
        },
        "developer_settings": {
            "ingestion": {
                "context": {
                    "update_model": model,
                    "maintenance_model": model,
                    "check_additions": True,
                },
            },
            "jobs": {
                "conflict_discovery": {"enabled": False},
                "duplicate_review": {"enabled": False},
            },
            "community": {"enabled": False},
            "chat_compaction": {"enabled": False},
        },
    }
    if not args.no_jev:
        config["jev"] = {
            "endpoint": "https://openrouter.ai/api/alpha/decisions",
            "model": "typesafe/jev-1.13",
            "identity_mode": "observe",
            "visibility_mode": "active",
            "tool_preload_mode": "active",
        }
    return config


def _append(path: Path, row: dict) -> None:
    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(row, ensure_ascii=False) + "\n")


def _done(path: Path) -> set[str]:
    if not path.exists():
        return set()
    return {json.loads(line)["episode_id"] for line in path.read_text(encoding="utf-8").splitlines()}


async def _import_with_retry(history, exchanges) -> None:
    """Retry a lost database deadlock; imports skip what is already stored."""

    for attempt in range(IMPORT_ATTEMPTS):
        try:
            await history.import_exchanges(exchanges)
            return
        except StorageWriteError:
            if attempt == IMPORT_ATTEMPTS - 1:
                raise
            logger.warning("Import write failed; retrying (attempt %d)", attempt + 1)
            await asyncio.sleep(1)


async def _context_markdown(runtime, project, revision) -> str:
    if revision is None:
        return ""
    snapshot = await runtime.resources.knowledge_store.get_project_context_snapshot(
        str(revision.revision_id),
        user_name=runtime.sessions.user_name,
        project_id=project.project_id,
    )
    return render_context_markdown(snapshot, project.compiled_domain)


async def _spent(runtime) -> float:
    row = await runtime.resources.postgres.fetch_one(
        "SELECT COALESCE(sum(spent_usd), 0) AS spent FROM public.llm_budget_windows"
    )
    return float(row["spent"])


async def _single_read(project, context_md: str, question: str) -> tuple[str, dict]:
    """Project Context, then one Episode search with the Episodes' source messages."""

    retrieval = project.knowledge_retrieval
    found = await retrieval.episode_check(question, session_id=SINGLE_READ_SESSION)
    parts = [f"# Project Context\n\n{context_md}"] if context_md else []
    episode_ids = []
    if found.get("resolution") == "fallback":
        parts.extend(json.dumps(message, ensure_ascii=False, default=str)
                     for message in found.get("results", []))
    else:
        for group in found.get("results", []):
            for episode in group.get("episodes", []):
                episode_ids.append(episode.get("episode_id"))
                parts.append(json.dumps(episode, ensure_ascii=False, default=str))
                sources = await retrieval.read_episode(
                    episode["episode_id"], session_id=SINGLE_READ_SESSION
                )
                parts.extend(json.dumps(source, ensure_ascii=False, default=str)
                             for source in sources)
    return "\n\n".join(parts), {"resolution": found.get("resolution"), "episode_ids": episode_ids}


async def _answer_single(client: AsyncOpenAI, model: str, memory: str, question: str):
    response = await client.chat.completions.create(
        model=model,
        messages=[{"role": "user", "content": UNIFIED_ANSWER_PROMPT.format(
            context=memory, question=question)}],
        temperature=0,
        max_tokens=500,
        extra_body={"usage": {"include": True}},
    )
    usage = response.usage.model_dump() if response.usage else {}
    return (response.choices[0].message.content or "").strip(), usage


async def _answer_agent(runtime, project_id: str, model: str, question: str):
    """Ask in a new session, deleted after, so no answer becomes memory."""

    session = await runtime.sessions.create_session(project_id, model=model)
    tools = []
    try:
        stream = await session.open_agent_run_stream(Message(content=question))
        answer, usage = None, None
        async for event in stream:
            data = event.get("data") or {}
            name = event.get("event")
            if name in TRACED_EVENTS:
                tools.append({"event": name, **{k: data.get(k) for k in ("tool", "name", "args", "error") if k in data}})
            if name == "response":
                answer, usage = data.get("content", ""), data.get("usage")
            elif name == "clarification":
                answer, usage = data.get("question", ""), data.get("usage")
            elif name == "error":
                raise RuntimeError(f"Agent run failed: {data}")
        if answer is None:
            raise RuntimeError("Agent run ended without an answer")
        return answer, usage, tools
    finally:
        await runtime.sessions.delete_session(session.session_id)


async def _replay(runtime, scenario: Scenario, args, domain, client, out: Path, passes) -> dict:
    name = f"meme-{scenario.episode_id}"
    # A scenario cut off earlier starts over in a clean project.
    for row in await runtime.projects.list_projects():
        if row["name"] == name and row["status"] != "deleted":
            await runtime.projects.delete_project(row["id"])
    project_id = (await runtime.projects.create_project(name, domain))["id"]
    history = await runtime.sessions.create_session(project_id)
    project = history.project
    started = time.monotonic()
    spent_start = await _spent(runtime)
    imported = 0
    timings = {}
    try:
        for checkpoint in scenario.checkpoints:
            build_started = time.monotonic()
            revision = None
            for session in scenario.sessions[imported:checkpoint.sessions_through]:
                set_test_clock(_ReplayClock(session.started_at))
                if session.exchanges:
                    await _import_with_retry(history, session.exchanges)
                revision = await project.wait_for_semantic_idle(timeout_s=args.settle_timeout)
            imported = checkpoint.sessions_through
            if revision is None:
                revision = await project.wait_for_semantic_idle(timeout_s=args.settle_timeout)
            context_md = await _context_markdown(runtime, project, revision)
            snapshot_dir = out / "snapshots" / scenario.episode_id
            snapshot_dir.mkdir(parents=True, exist_ok=True)
            (snapshot_dir / f"{checkpoint.name}.md").write_text(context_md, encoding="utf-8")
            timings[f"build_{checkpoint.name}_s"] = round(time.monotonic() - build_started, 1)

            ask_started = time.monotonic()
            for index, question in enumerate(checkpoint.questions):
                base = {
                    "episode_id": scenario.episode_id,
                    "checkpoint": checkpoint.name,
                    "index": index,
                    "question_id": f"{scenario.episode_id}-{checkpoint.name}-{index}",
                    "question": question["question"],
                    "task_type": question["task_type"],
                }
                set_test_clock(_ReplayClock(checkpoint.asked_at))
                if "single" in passes:
                    t0 = time.monotonic()
                    try:
                        memory, found = await _single_read(project, context_md, question["question"])
                        answer, usage = await _answer_single(client, args.model, memory, question["question"])
                        _append(out / "answers_single.jsonl", {**base, "answer": answer, "usage": usage,
                                                              "seconds": round(time.monotonic() - t0, 2)})
                        _append(out / "retrievals.jsonl", {**base, **found, "memory_chars": len(memory),
                                                          "memory": memory})
                    except Exception as exc:
                        _append(out / "errors.jsonl", {**base, "pass": "single", "error": repr(exc),
                                                      "traceback": traceback.format_exc()})
                if "agent" in passes:
                    t0 = time.monotonic()
                    try:
                        answer, usage, tools = await _answer_agent(
                            runtime, project_id, args.model, question["question"])
                        _append(out / "answers_agent.jsonl", {**base, "answer": answer, "usage": usage,
                                                             "seconds": round(time.monotonic() - t0, 2)})
                        _append(out / "traces_agent.jsonl", {**base, "tools": tools})
                    except Exception as exc:
                        _append(out / "errors.jsonl", {**base, "pass": "agent", "error": repr(exc),
                                                      "traceback": traceback.format_exc()})
            timings[f"ask_{checkpoint.name}_s"] = round(time.monotonic() - ask_started, 1)
    finally:
        await runtime.sessions.deactivate_runtime_session(history.session_id)
    windows = await runtime.resources.postgres.fetch_one(
        "SELECT count(*) AS count FROM public.project_semantic_windows WHERE project_id = %s",
        (project_id,),
    )
    return {
        "episode_id": scenario.episode_id,
        "project_id": project_id,
        "sessions": len(scenario.sessions),
        "windows": windows["count"],
        "seconds": round(time.monotonic() - started, 1),
        **timings,
        "knoggin_spent_usd": round(await _spent(runtime) - spent_start, 4),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }


async def main() -> int:
    args = _args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    # Knoggin logs through loguru, which defaults to DEBUG.
    from loguru import logger as engine_logger

    engine_logger.remove()
    engine_logger.add(sys.stderr, level=os.environ.get("MEME_ENGINE_LOG_LEVEL", "INFO"))
    os.environ.setdefault("TQDM_DISABLE", "1")
    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        sys.exit("Set DATABASE_URL to a database used only for this benchmark")
    key = os.environ.get("OPENROUTER_API_KEY")
    if not key:
        sys.exit("Set OPENROUTER_API_KEY")
    passes = [p for p in args.passes.split(",") if p]
    if set(passes) - set(PASSES):
        sys.exit(f"--passes takes {','.join(PASSES)}")
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)

    scenarios = load_scenarios(args.data, args.episodes.split(",") if args.episodes else None)
    if args.limit:
        scenarios = scenarios[: args.limit]
    done = _done(out / "episodes.jsonl")
    pending = [s for s in scenarios if s.episode_id not in done]
    logger.info("%d scenarios selected, %d left to run", len(scenarios), len(pending))

    domain_payload = json.loads(args.domain.read_text(encoding="utf-8"))
    domain = DomainConfig.from_mapping(domain_payload)
    config = _config(args)
    (out / "config").mkdir(parents=True, exist_ok=True)
    (out / "config" / "knoggin.yml").write_text(yaml.safe_dump(config), encoding="utf-8")
    sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO, capture_output=True, text=True).stdout.strip()
    dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=REPO,
                           capture_output=True, text=True).stdout.strip()
    manifest = {
        "git_sha": sha,
        "git_dirty": bool(dirty),
        "dataset": str(args.data),
        "dataset_sha256": hashlib.sha256(args.data.read_bytes()).hexdigest(),
        "episode_ids": [s.episode_id for s in scenarios],
        "model": args.model,
        "passes": passes,
        "answer_prompt": "meme (single pass); question as asked (agent pass)",
        "config": config,
        "domain": domain_payload,
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    migrate(database_url)
    client = AsyncOpenAI(base_url="https://openrouter.ai/api/v1", api_key=key)
    runtime = await ApplicationRuntime.start(user_name=args.user_name, config_dir=out / "config")
    failures = 0
    try:
        for number, scenario in enumerate(pending, 1):
            logger.info("[%d/%d] %s (%d sessions)", number, len(pending),
                        scenario.episode_id, len(scenario.sessions))
            try:
                result = await _replay(runtime, scenario, args, domain, client, out, passes)
            except Exception as exc:
                failures += 1
                logger.error("%s failed: %s", scenario.episode_id, exc)
                _append(out / "errors.jsonl", {"episode_id": scenario.episode_id, "error": repr(exc),
                                              "traceback": traceback.format_exc()})
                continue
            finally:
                reset_clock()
            _append(out / "episodes.jsonl", result)
            logger.info("%s done: %s", scenario.episode_id, result)
    finally:
        manifest["finished_at"] = datetime.now(timezone.utc).isoformat()
        (out / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        await runtime.shutdown()
        await client.close()
    logger.info("Done: %d scenarios, %d failures", len(pending), failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
