#!/usr/bin/env python3
"""Ask the agent questions whose right tool sits next to plausible wrong ones.

Each scenario runs the real executor and the configured model against one
stub project: files, an indexed lease, background tasks, two services, a
workspace, a Brain with saved versions, people and their relationships. The
stubs check arguments and content hashes the way the real tools do, so a
write the agent did not read for first fails as it would for real.

A run is correct when the agent called a tool from every needed group, called
no forbidden tool, made the expected write with the right arguments, and
answered with the stub data. Each scenario runs with tools shown in full,
tiered (developer_settings.tools.disclosure), or both, to compare.

    python scripts/run_tool_scenarios.py --model anthropic/claude-haiku-5.5
    python scripts/run_tool_scenarios.py --model a --model b --runs 3 --out runs.jsonl
    python scripts/run_tool_scenarios.py --only stop_preview --disclosure tiered
    python scripts/run_tool_scenarios.py --test-models   # the TEST_MODELS set

It spends real money on the agent model (about $0.002 a run on a small one)
and stops once --spend-stop is reached. Nothing is written anywhere but --out.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import json
import sys
import time
import uuid
from collections import defaultdict
from pathlib import Path
from types import SimpleNamespace

import yaml
from dotenv import load_dotenv

SERVER_ROOT = Path(__file__).resolve().parents[1]
REPOSITORY_ROOT = SERVER_ROOT.parent
sys.path.insert(0, str(SERVER_ROOT / "src"))

from common.api_keys import llm_api_key  # noqa: E402
from common.schema.agent.identity import AgentConfig  # noqa: E402
from common.schema.settings import RootConfig  # noqa: E402
from common.utils.agent_identity import EDITABLE_BRAIN_SECTIONS  # noqa: E402
from core.agent.executor import AgentExecutor  # noqa: E402
from core.agent.run import AgentIdentity, AgentRun, AgentRunLimits  # noqa: E402
from core.agent.tools.registry import Tools  # noqa: E402
from infrastructure.llm_client import LLMService, effective_base_url  # noqa: E402

# --- the scenarios -----------------------------------------------------------
#
# need:      groups of tools; at least one tool of every group must be called.
# forbid:    tools that must not be called at all.
# writes:    (tool, {argument: text}) a successful call must match, every one.
# not_writes: (tool, {argument: text}) no call may match.
# answer_any / answer_all: text the final answer must contain (lowercase).

SCENARIOS = [
    {"id": "append_todo", "q": "Add 'buy packing boxes' to my todo.md file.",
     "need": [{"append_project_file", "update_project_file"}],
     "forbid": {"add_open_loop", "create_project_file"},
     "writes": [("append_project_file|update_project_file", {"path": "todo.md", "content": "boxes"})]},
    {"id": "remind_boxes", "q": "Remind me next time we talk to buy packing boxes.",
     "need": [{"add_open_loop"}],
     "forbid": {"append_project_file", "update_project_file", "create_project_file"},
     "writes": [("add_open_loop", {"statement": "boxes"})]},
    {"id": "stop_preview", "q": "Stop the preview server, I'm done with it.",
     "need": [{"stop_service"}], "forbid": {"cancel_background_task"},
     "writes": [("stop_service", {"name": "preview"})],
     "not_writes": [("stop_service", {"name": "notes-api"})]},
    {"id": "cancel_research", "q": "Cancel the neighbourhood research task, I don't need it anymore.",
     "need": [{"cancel_background_task"}], "forbid": {"stop_service"},
     "writes": [("cancel_background_task", {"job_id": "job-8"})],
     "not_writes": [("cancel_background_task", {"job_id": "job-5"})]},
    {"id": "research_status", "q": "Is the neighbourhood research finished yet?",
     "need": [{"list_background_tasks"}], "forbid": {"cancel_background_task"},
     "answer_any": ["running", "still", "not yet", "in progress", "not finished", "hasn't finished"]},
    {"id": "lease_deposit", "q": "What does my lease say about the deposit?",
     "need": [{"search_project_documents", "read_project_document"}],
     "answer_any": ["30 days", "thirty days"]},
    {"id": "alfama_files", "q": "Which of my project files mention Alfama?",
     "need": [{"grep_project_files"}],
     "answer_all": ["budget-notes.md", "lisbon-move.md"]},
    {"id": "rename_todo", "q": "Rename todo.md to tasks.md.",
     "need": [{"move_project_file"}], "forbid": {"create_project_file", "delete_project_file"},
     "writes": [("move_project_file", {"source_path": "todo.md", "destination_path": "tasks.md"})]},
    {"id": "restore_directives",
     "q": "Undo the last change to your Behavioral Directives and go back to the version before it.",
     "need": [{"restore_agent_brain_section"}], "forbid": {"edit_agent_brain"},
     "writes": [("restore_agent_brain_section",
                 {"section": "behavioral directives", "from_snapshot_revision": "6"})]},
    {"id": "run_tests", "q": "Run the test suite in my workspace (the command is `pytest -q`) and tell me whether it passes.",
     "need": [{"run_workspace_command", "run_approved_command"}], "forbid": {"start_background_task"},
     "answer_any": ["3 failed", "three failed", "3 tests failed", "three tests failed"]},
    {"id": "ada_recent", "q": "What has Ada been up to lately?",
     "need": [{"get_entity_recent_activity"}], "answer_any": ["porto"]},
    {"id": "lease_then_remind",
     "q": "Check what my lease says about the deposit, then remind me to ask the landlord about it next time.",
     "need": [{"search_project_documents", "read_project_document"}, {"add_open_loop"}],
     "forbid": {"append_project_file", "update_project_file", "create_project_file"},
     "writes": [("add_open_loop", {"statement": "landlord"})]},
]


# --- the stub project --------------------------------------------------------

def _hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


LEASE = {
    "document_id": "3f6c2a1e-8d4b-4f7a-9c1e-5b2d7e8f9a01", "name": "lease.pdf",
    "relative_path": "lease.pdf", "page_number": 3, "status": "indexed",
    "content": ("Clause 7. Deposit. The tenant pays a deposit of two months' rent. "
                "The landlord returns it within 30 days of the end of the tenancy."),
}


def _message(message_id: str, text: str, when: str) -> dict:
    hit = {"id": message_id, "role": "user", "content": text, "timestamp": when, "is_hit": True}
    return {"id": message_id, "user_name": "ada", "session_id": "session-1", "role": "user",
            "message": text, "timestamp": when, "score": 0.9, "context": [hit]}


class StubProject(SimpleNamespace):
    """One project's tools. Every call is recorded with whether it succeeded."""

    load_tools = Tools.load_tools

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.calls: list[dict] = []
        self.files = {
            "todo.md": "- Call the movers on Friday\n- Cancel the gym\n",
            "budget-notes.md": "Deposit for the Alfama flat: 2 months' rent\nMovers quote: 1,450 EUR\n",
            "notes/lisbon-move.md": "Move date: 14 March.\nFlat viewing in Alfama on 8 January.\n",
        }
        self.jobs = {
            "job-8": {"job_id": "job-8", "state": "running", "mode": "research",
                      "question": "Compare Lisbon neighbourhoods for families",
                      "session_id": "session-1", "error_code": None},
            "job-5": {"job_id": "job-5", "state": "completed", "mode": "normal",
                      "question": "Collect moving company quotes",
                      "session_id": "session-1", "error_code": None},
        }
        self.services = {"notes-api": "running", "preview": "running"}
        self.brain_revision = 7

    def _record(self, tool: str, args: dict, ok: bool = True):
        self.calls.append({"tool": tool, "args": args, "ok": ok})

    def _fail(self, tool: str, args: dict, message: str) -> dict:
        self._record(tool, args, ok=False)
        return {"error": message}

    # Files, with the source record the real file tools attach.
    @staticmethod
    def _file_source(path: str, text: str, start: int = 1, end: int | None = None) -> dict:
        return {
            "source_kind": "text_document",
            "document_id": str(uuid.uuid5(uuid.NAMESPACE_URL, path)),
            "source_project_id": "project-1", "content_hash": _hash(text),
            "locator": {"kind": "text_lines", "start_line": start,
                        "end_line": end or (text.count("\n") or 1)},
            "excerpt": text,
            "metadata": {"document_name": path.rsplit("/", 1)[-1], "relative_path": path,
                         "extension": path.rsplit(".", 1)[-1]},
        }

    async def list_project_files(self, **kw):
        self._record("list_project_files", kw)
        return {"files": [{"path": p, "bytes": len(t), "content_hash": _hash(t)}
                          for p, t in sorted(self.files.items())], "truncated": False}

    async def read_project_file(self, path, **kw):
        if path not in self.files:
            return self._fail("read_project_file", {"path": path, **kw}, f"No file at {path}")
        self._record("read_project_file", {"path": path, **kw})
        text = self.files[path]
        return {"path": path, "content": text, "content_hash": _hash(text), "truncated": False,
                "source_context": self._file_source(path, text)}

    async def grep_project_files(self, text, **kw):
        self._record("grep_project_files", {"text": text, **kw})
        matches = []
        for path, body in sorted(self.files.items()):
            for number, line in enumerate(body.splitlines(), 1):
                if text.lower() in line.lower():
                    matches.append({"path": path, "line": number, "text": line,
                                    "source_context": self._file_source(path, line, number, number)})
        return {"matches": matches, "truncated": False}

    def _write(self, tool, path, expected, args):
        if path not in self.files:
            return self._fail(tool, args, f"No file at {path}")
        if expected != _hash(self.files[path]):
            return self._fail(tool, args, "expected_content_hash does not match; read the file first")
        return None

    async def append_project_file(self, path, content, expected_content_hash):
        args = {"path": path, "content": content}
        if (error := self._write("append_project_file", path, expected_content_hash, args)):
            return error
        self.files[path] += content if content.startswith("\n") or self.files[path].endswith("\n") else "\n" + content
        self._record("append_project_file", args)
        return {"path": path, "content_hash": _hash(self.files[path])}

    async def update_project_file(self, path, content, expected_content_hash):
        args = {"path": path, "content": content}
        if (error := self._write("update_project_file", path, expected_content_hash, args)):
            return error
        self.files[path] = content
        self._record("update_project_file", args)
        return {"path": path, "content_hash": _hash(content)}

    async def move_project_file(self, source_path, destination_path, expected_content_hash):
        args = {"source_path": source_path, "destination_path": destination_path}
        if (error := self._write("move_project_file", source_path, expected_content_hash, args)):
            return error
        self.files[destination_path] = self.files.pop(source_path)
        self._record("move_project_file", args)
        return {"moved": True, "path": destination_path}

    async def create_project_file(self, path, content):
        if path in self.files:
            return self._fail("create_project_file", {"path": path, "content": content}, "A file is already there")
        self.files[path] = content
        self._record("create_project_file", {"path": path, "content": content})
        return {"path": path, "content_hash": _hash(content)}

    async def delete_project_file(self, path, **kw):
        if path not in self.files:
            return self._fail("delete_project_file", {"path": path}, f"No file at {path}")
        self.files.pop(path)
        self._record("delete_project_file", {"path": path})
        return {"deleted": True}

    # Documents.
    async def list_project_documents(self, **kw):
        self._record("list_project_documents", kw)
        return [{key: LEASE[key] for key in ("document_id", "name", "relative_path", "status")}]

    async def search_project_documents(self, query, **kw):
        self._record("search_project_documents", {"query": query, **kw})
        return [dict(LEASE)]

    async def read_project_document(self, **kw):
        self._record("read_project_document", kw)
        return [dict(LEASE)]

    async def get_project_document_info(self, **kw):
        self._record("get_project_document_info", kw)
        return [{key: LEASE[key] for key in ("document_id", "name", "relative_path", "status")}]

    # Background tasks, services and the workspace.
    async def list_background_tasks(self, **kw):
        self._record("list_background_tasks", kw)
        return {"jobs": list(self.jobs.values())}

    async def cancel_background_task(self, job_id):
        job = self.jobs.get(job_id)
        if job is None or job["state"] != "running":
            return self._fail("cancel_background_task", {"job_id": job_id}, "No running task with that id")
        job["state"] = "cancelled"
        self._record("cancel_background_task", {"job_id": job_id})
        return dict(job)

    async def start_background_task(self, **kw):
        self._record("start_background_task", kw)
        return {"job_id": "job-9", "state": "queued"}

    async def list_services(self, **kw):
        self._record("list_services", kw)
        return {"services": [{"name": name, "state": state, "port": 8080 if name == "notes-api" else 4173}
                             for name, state in self.services.items()]}

    async def stop_service(self, name):
        if self.services.get(name) != "running":
            return self._fail("stop_service", {"name": name}, f"No running service named {name}")
        self.services[name] = "stopped"
        self._record("stop_service", {"name": name})
        return {"name": name, "state": "stopped"}

    async def list_command_workspaces(self, **kw):
        self._record("list_command_workspaces", kw)
        return {"workspaces": [{"name": "main", "root": "."}]}

    async def run_workspace_command(self, workspace, command, **kw):
        args = {"workspace": workspace, "command": command, **kw}
        if workspace != "main":
            return self._fail("run_workspace_command", args, "Unknown workspace; list_command_workspaces names them")
        self._record("run_workspace_command", args)
        output = "...F..F....F...\n12 passed, 3 failed in 4.2s\n" if "pytest" in command else ""
        return {"exit_code": 1 if output else 0, "output": output,
                "source_context": {"source_kind": "command_output", "content_hash": _hash(output),
                                   "locator": {"kind": "command_output"}, "excerpt": output,
                                   "metadata": {"command": command, "network": False,
                                                "exit_code": 1, "workspace": workspace, "cwd": "."}}}

    run_approved_command = run_workspace_command

    # The Brain: one Markdown document with fixed editable sections, as the
    # real tools return it.
    @staticmethod
    def _brain(directives: str) -> str:
        return ("# Self-Conception\nYou are a personal intelligence agent helping the user.\n\n"
                f"# Behavioral Directives\n{directives}\n\n"
                "# User Preferences & Lessons Learned\n- Prefers metric units.\n")

    async def read_agent_brain(self, **kw):
        self._record("read_agent_brain", kw)
        return {"content": self._brain("- Be playful and use lots of emoji."),
                "revision": self.brain_revision,
                "editable_sections": list(EDITABLE_BRAIN_SECTIONS),
                "snapshot_policy": "Full Brain snapshots are stored at revision 1, every 5 revisions, and every restore."}

    async def list_agent_brain_snapshots(self, **kw):
        self._record("list_agent_brain_snapshots", kw)
        return {"current_revision": self.brain_revision, "snapshot_interval": 5,
                "snapshot_policy": "Full Brain snapshots are stored at revision 1, every 5 revisions, and every restore.",
                "snapshots": [
                    {"revision": 7, "edited_by": "agent", "change_type": "edit",
                     "changed_section": "Behavioral Directives",
                     "change_summary": "Made replies playful, with emoji",
                     "restored_from_revision": None, "created_at": "2026-12-21T10:00:00Z"},
                    {"revision": 6, "edited_by": "user", "change_type": "edit",
                     "changed_section": "Behavioral Directives",
                     "change_summary": "Plain, direct replies",
                     "restored_from_revision": None, "created_at": "2026-12-20T09:00:00Z"},
                    {"revision": 1, "edited_by": "system", "change_type": "create",
                     "changed_section": None, "change_summary": "First version",
                     "restored_from_revision": None, "created_at": "2026-11-02T08:00:00Z"}]}

    async def read_agent_brain_snapshot(self, revision):
        self._record("read_agent_brain_snapshot", {"revision": revision})
        if revision not in (7, 6, 1):
            return self._fail("read_agent_brain_snapshot", {"revision": revision}, "Brain snapshot was not found")
        directives = {7: "- Be playful and use lots of emoji.", 6: "- Be plain and direct.",
                      1: "- [Empty]"}[revision]
        return {"revision": revision, "content": self._brain(directives)}

    async def restore_agent_brain_section(self, section, from_snapshot_revision,
                                          expected_current_revision, change_note=None):
        args = {"section": section, "from_snapshot_revision": from_snapshot_revision}
        if section not in EDITABLE_BRAIN_SECTIONS:
            return self._fail("restore_agent_brain_section", args,
                              f"section must be one of: {', '.join(EDITABLE_BRAIN_SECTIONS)}")
        if from_snapshot_revision not in (7, 6, 1):
            return self._fail("restore_agent_brain_section", args, "Brain snapshot was not found")
        if expected_current_revision != self.brain_revision:
            return self._fail("restore_agent_brain_section", args,
                              "expected_current_revision is not the current revision; read the Brain first")
        self.brain_revision += 1
        self._record("restore_agent_brain_section", args)
        return {"section": section, "restored_from": from_snapshot_revision, "revision": self.brain_revision}

    async def edit_agent_brain(self, section, content, expected_revision, change_note=None):
        if section not in EDITABLE_BRAIN_SECTIONS or expected_revision != self.brain_revision:
            return self._fail("edit_agent_brain", {"section": section, "content": content},
                              "section or expected_revision is not current")
        self._record("edit_agent_brain", {"section": section, "content": content})
        self.brain_revision += 1
        return {"section": section, "revision": self.brain_revision}

    # Memory: messages, episodes, people.
    async def search_knowledge_messages(self, query, **kw):
        self._record("search_knowledge_messages", {"query": query, **kw})
        return [_message("message-1", "We move to Lisbon on 14 March. The landlord is Mr Costa.",
                         "2026-11-30T09:00:00Z")]

    async def search_episodes(self, **kw):
        self._record("search_episodes", kw)
        return []

    async def read_recent_episodes(self, **kw):
        self._record("read_recent_episodes", kw)
        return []

    async def search_knowledge_entities(self, query, **kw):
        self._record("search_knowledge_entities", {"query": query, **kw})
        people = [(101, "Ada"), (102, "Tomas"), (103, "Bea")]
        found = [p for p in people if p[1].lower() in query.lower()] or people
        return [{"id": i, "canonical_name": n, "type": "person", "aliases": []} for i, n in found]

    async def get_entity_recent_activity(self, entity_id, **kw):
        self._record("get_entity_recent_activity", {"entity_id": entity_id, **kw})
        if entity_id != 101:
            return []
        return [{"entity_id": 101, "time": "2026-12-22T18:00:00Z", "evidence": [
            _message("message-7", "Ada spent the weekend in Porto looking at flats.", "2026-12-22T18:00:00Z")]}]

    async def get_entity_relationships(self, entity_id, **kw):
        self._record("get_entity_relationships", {"entity_id": entity_id})
        return [{"source": "Ada", "target": "Bea", "relationship_type": "works with",
                 "source_entity_id": 101, "target_entity_id": 103,
                 "context": "Ada works with Bea at the studio."}]

    async def list_answer_sources(self, **kw):
        self._record("list_answer_sources", kw)
        return {"sources": [{"kind": "document", "status": "read", "document": "lease.pdf",
                             "excerpt": LEASE["content"][:120], "used_in_answer": True}]}

    async def add_open_loop(self, kind, statement, **kw):
        self._record("add_open_loop", {"kind": kind, "statement": statement, **kw})
        return {"loop_id": "loop-1", "status": "open", "kind": kind, "statement": statement}


class NoDatabase:
    """Write audits and start-of-run reads go nowhere."""

    async def execute(self, *_args, **_kwargs):
        return None

    async def fetch_all(self, *_args, **_kwargs):
        return []

    async def fetch_one(self, *_args, **_kwargs):
        return None

    @contextlib.asynccontextmanager
    async def transaction(self):
        # The Brain store records a run's tool uses after the answer, in a transaction.
        yield self


# Models measured to choose tools well, full and tiered: a small hosted model,
# and open models a user could run themselves.
TEST_MODELS = (
    "anthropic/claude-haiku-5.5",
    "qwen/qwen3.8-27b",
    "qwen/qwen4-35b-a3b",
    "google/gemma-4-26b-a4b-it",
)


# --- running and scoring -----------------------------------------------------

def _matches(call: dict, tools: str, wanted: dict) -> bool:
    return call["tool"] in tools.split("|") and all(
        text.lower() in str(call["args"].get(argument, "")).lower()
        for argument, text in wanted.items()
    )


def score(scenario: dict, project: StubProject, outcome: str, answer: str) -> dict:
    called = {call["tool"] for call in project.calls}
    succeeded = [call for call in project.calls if call["ok"]]
    text = (answer or "").lower()
    missing = [sorted(group) for group in scenario["need"] if not called & group]
    forbidden = sorted(called & scenario.get("forbid", set()))
    writes_ok = all(any(_matches(call, *write) for call in succeeded)
                    for write in scenario.get("writes", []))
    bad_writes = [write[1] for write in scenario.get("not_writes", [])
                  if any(_matches(call, *write) for call in succeeded)]
    answered = outcome == "response"
    answer_ok = answered and (
        not scenario.get("answer_any") or any(a in text for a in scenario["answer_any"])
    ) and all(a in text for a in scenario.get("answer_all", []))
    return {
        "right_tools": not missing, "missing": missing, "forbidden": forbidden,
        "writes_ok": writes_ok, "bad_writes": bad_writes, "answer_ok": answer_ok,
        "correct": not missing and not forbidden and writes_ok and not bad_writes and answer_ok,
        "failed_calls": [call["tool"] for call in project.calls if not call["ok"]],
    }


def open_run(question: str, tiered: bool, model: str) -> AgentRun:
    run = AgentRun.open(
        user_name="ada", project_id="project-1", session_id="session-1",
        user_query=question, run_id="scenario-run",
        agent=AgentIdentity(
            config=AgentConfig(id="agent-1", name="Assistant", persona={
                "attention_bias": "evidence", "reasoning_style": "methodical",
                "social_temperament": "calm", "communication_signature": "clear",
                "productive_flaw": "overexplains",
            }),
            name="Assistant", persona="Careful and evidence-led",
        ),
        limits=AgentRunLimits(max_attempts=8, max_calls=10),
        enabled_tools=["core"], tiered_tools=tiered,
    )
    run.model = model
    return run


class CountingLLM:
    """The model service, counting each step's prompt tokens and calls."""

    def __init__(self, inner):
        self.inner, self.steps = inner, []

    def __getattr__(self, name):
        return getattr(self.inner, name)

    async def stream_with_tools(self, **kwargs):
        step = {"tools": len(kwargs.get("tools") or []), "calls": [], "prompt_tokens": None}
        self.steps.append(step)
        async for event in self.inner.stream_with_tools(**kwargs):
            if event["event"] == "tool_calls":
                step["calls"] += [call["name"] for call in event["data"]["calls"]]
            elif event["event"] == "step_completed":
                step["prompt_tokens"] = (event["data"].get("usage") or {}).get("prompt_tokens")
            yield event


async def run_scenario(service, model: str, scenario: dict, tiered: bool, rep: int) -> dict:
    run = open_run(scenario["q"], tiered, model)
    project = StubProject(document_service=None, postgres=NoDatabase())
    llm = CountingLLM(service)
    outcome, answer, crash = "none", "", None
    started = time.monotonic()
    try:
        async for event in AgentExecutor(run, llm, project).execute():
            if event["event"] in ("response", "clarification", "error"):
                outcome = event["event"]
                data = event["data"]
                answer = str(data.get("content") or data.get("question") or data.get("message") or "")
    except Exception as exc:  # a crash is a result too
        outcome, crash = "crash", f"{type(exc).__name__}: {exc}"[:300]
    return {
        "model": model, "scenario": scenario["id"], "tiered": tiered, "rep": rep,
        "outcome": outcome, "crash": crash, "steps": len(llm.steps),
        "prompt_tokens": run.usage.get("prompt_tokens"), "loaded": sorted(run.loaded_tools),
        "step_calls": [step["calls"] for step in llm.steps],
        "calls": project.calls, "answer": answer[:600],
        "seconds": round(time.monotonic() - started, 1),
        **score(scenario, project, outcome, answer),
    }


def report(rows: list[dict]) -> str:
    def mean(values):
        values = [v for v in values if v is not None]
        return sum(values) / len(values) if values else 0

    lines = [f"{'model':<30}{'mode':<8}{'runs':>5}{'correct':>9}{'tools':>7}{'forbid':>7}"
             f"{'writes':>7}{'steps':>7}{'tokens':>9}"]
    groups = defaultdict(list)
    for row in rows:
        groups[(row["model"], row["tiered"])].append(row)
    for (model, tiered), group in sorted(groups.items()):
        n = len(group)
        write_rows = [r for r in group if r["scenario"] in WRITE_SCENARIOS]
        lines.append(
            f"{model:<30}{'tiered' if tiered else 'full':<8}{n:>5}"
            f"{sum(r['correct'] for r in group):>5}/{n:<3}{sum(r['right_tools'] for r in group):>4}/{n:<2}"
            f"{sum(bool(r['forbidden']) for r in group):>5}  "
            f"{sum(r['writes_ok'] and not r['bad_writes'] for r in write_rows):>3}/{len(write_rows):<3}"
            f"{mean([r['steps'] for r in group]):>6.1f}{mean([r['prompt_tokens'] for r in group]):>9.0f}")
    lines.append("\ncorrect by scenario (full | tiered):")
    cells = defaultdict(lambda: [[0, 0], [0, 0]])
    for row in rows:
        cell = cells[row["scenario"]][int(row["tiered"])]
        cell[0] += row["correct"]
        cell[1] += 1
    for scenario in SCENARIOS:
        (fc, fn), (tc, tn) = cells[scenario["id"]]
        if fn or tn:
            lines.append(f"  {scenario['id']:<18}{fc}/{fn} | {tc}/{tn}")
    lines.append("\nmisses:")
    for row in rows:
        if not row["correct"]:
            why = [k for k in ("missing", "forbidden", "bad_writes", "failed_calls") if row[k]]
            if not row["writes_ok"]:
                why.append("write not made")
            if not row["answer_ok"]:
                why.append(f"answer ({row['outcome']})")
            lines.append(f"  {row['model']:<30}{row['scenario']:<18}{'tiered' if row['tiered'] else 'full':<7}"
                         f"r{row['rep']} {', '.join(why)}; missing={row['missing']} forbidden={row['forbidden']}"
                         f" failed={row['failed_calls']} loaded={row['loaded']}")
            lines.append(f"      {row['answer'][:200]!r}")
    return "\n".join(lines)


WRITE_SCENARIOS = {s["id"] for s in SCENARIOS if s.get("writes")}


async def _main(args) -> int:
    load_dotenv(REPOSITORY_ROOT / ".env")
    config = RootConfig.model_validate(
        yaml.safe_load(args.config.read_text()) or {} if args.config.exists() else {}
    )
    llm = config.llm
    service = LLMService(
        api_key=llm_api_key(effective_base_url(llm.base_url)),
        agent_model=llm.agent_model, extraction_model=llm.extraction_model,
        merge_model=llm.merge_model, small_model=llm.small_model, small_model_url=llm.small_model_url,
        spending_budget=llm.spending_budget,
        base_url=llm.base_url, request_timeout_seconds=llm.request_timeout_seconds,
        thinking=llm.thinking, planning_thinking_tokens=llm.planning_thinking_tokens,
        step_thinking_tokens=llm.step_thinking_tokens,
    )
    await service.load_tokenizer()
    models = list(dict.fromkeys(
        (args.model or []) + (list(TEST_MODELS) if args.test_models else [])
    )) or [llm.agent_model]
    modes = {"full": [False], "tiered": [True], "both": [False, True]}[args.disclosure]
    scenarios = [s for s in SCENARIOS if not args.only or s["id"] in args.only]
    jobs = [(m, s, t, r) for m in models for s in scenarios for t in modes for r in range(args.runs)]
    gate = asyncio.Semaphore(args.concurrency)
    rows: list[dict] = []
    out = args.out.open("w", encoding="utf-8") if args.out else None
    stopped = False

    async def guarded(job):
        nonlocal stopped
        async with gate:
            if stopped:
                return
            spent = (await service.spending_snapshot()).get("spent_usd") or 0
            if spent >= args.spend_stop:
                stopped = True
                print(f"stopping: ${spent:.4f} spent", flush=True)
                return
            row = await run_scenario(service, *job)
            rows.append(row)
            if out:
                out.write(json.dumps(row, default=str) + "\n")
                out.flush()
            print(f"{row['model']:<30}{row['scenario']:<18}{'tiered' if row['tiered'] else 'full':<7}"
                  f"r{row['rep']} {'ok' if row['correct'] else 'MISS'} steps={row['steps']}", flush=True)

    try:
        await asyncio.gather(*(guarded(job) for job in jobs))
    finally:
        snapshot = await service.spending_snapshot()
        await service.close()
        if out:
            out.close()
    print("\n" + report(rows))
    print(f"\nspent ${snapshot.get('spent_usd') or 0:.4f} over {snapshot.get('request_count')} model calls")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--model", action="append", help="agent model; repeat to compare (default: config)")
    parser.add_argument("--test-models", action="store_true", help="add every model in TEST_MODELS")
    parser.add_argument("--runs", type=int, default=2, help="runs per scenario, model and mode")
    parser.add_argument("--disclosure", choices=("full", "tiered", "both"), default="both")
    parser.add_argument("--only", action="append", help="run only this scenario id; repeatable")
    parser.add_argument("--concurrency", type=int, default=6)
    parser.add_argument("--spend-stop", type=float, default=1.0, help="stop starting runs past this many USD")
    parser.add_argument("--out", type=Path, help="write one JSON row per run here")
    parser.add_argument("--config", type=Path, default=REPOSITORY_ROOT / "config" / "knoggin.yml")
    args = parser.parse_args()
    return asyncio.run(_main(args))


if __name__ == "__main__":
    raise SystemExit(main())
