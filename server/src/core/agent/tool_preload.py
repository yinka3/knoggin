"""Tiered tools: JEV loads the listed tools a message will likely need.

With tiered disclosure most tools are listed one line each, and a step has
to call load_tools before it can use one. That load costs a step. At a run's
start, one JEV request asks, for each group of listed tools, whether the
user's message will likely need it ("Does answering this need the project's
files?"). In active mode the groups above the threshold are loaded before the
first step; in observe they are only logged, so the choice can be checked
against what the run went on to load.

Only what the user wrote is asked about: pasted blocks and quoted earlier
answers are taken out, so pasted text cannot load tools. A wrong guess costs
little either way: a tool loaded for nothing is a few hundred prompt tokens,
and a group not loaded can still be loaded by the step.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Collection

from common.schema.jev import JevPolicy, NoulAnswer, NoulQuestion
from core.agent.run_settings_choice import users_own_words
from infrastructure.jev_client import JevWorkBudget

logger = logging.getLogger(__name__)

# Each group: what it is for, as a question asks it, and its listed tools.
TOOL_GROUPS: dict[str, tuple[str, frozenset[str]]] = {
    "project_files": (
        "reading, searching, creating, changing, moving or deleting files in the "
        "project's folder, or saving research findings to a file",
        frozenset({
            "list_project_files", "read_project_file", "grep_project_files",
            "create_project_file", "create_project_folder", "update_project_file",
            "append_project_file", "move_project_file", "delete_project_file",
            "save_findings",
        }),
    ),
    "documents": (
        "listing the project's uploaded documents or checking one document's details",
        frozenset({"list_project_documents", "get_project_document_info"}),
    ),
    "commands": (
        "running commands or scripts, or starting, stopping or listing services",
        frozenset({
            "list_command_workspaces", "run_workspace_command", "run_approved_command",
            "list_services", "start_service", "stop_service",
        }),
    ),
    "background_tasks": (
        "starting research or other work in the background, or cancelling it",
        frozenset({"start_background_task", "cancel_background_task"}),
    ),
    "brain": (
        "reading or changing what the assistant has learned about the user and how "
        "to work (its Brain), or its earlier versions",
        frozenset({
            "read_agent_brain", "edit_agent_brain", "list_agent_brain_snapshots",
            "read_agent_brain_snapshot", "restore_agent_brain_section",
        }),
    ),
    "open_loops": (
        "noting a follow-up or reminder to come back to, or closing one that has "
        "been dealt with",
        frozenset({"add_open_loop", "close_open_loop"}),
    ),
    "relationships": (
        "how people, places or things are connected to each other, or correcting "
        "such a connection",
        frozenset({
            "get_entity_relationships", "find_relationship_path",
            "read_relationship_observation_evidence", "report_relationship_conflict",
        }),
    ),
    "activity": (
        "catching up on someone or something: what a person, group or project has "
        "been up to or doing lately; or what the user did or what happened on given "
        "dates: trips, purchases, meetings, events",
        frozenset({"get_entity_recent_activity", "list_events"}),
    ),
    "maintenance": (
        "duplicate people or things that should be merged, or the health of the "
        "assistant's memory and background work",
        frozenset({
            "inspect_duplicate_entities", "advise_entity_merge", "propose_entity_merge",
            "get_engine_health", "get_ingestion_health", "get_background_health",
            "get_resource_health",
        }),
    ),
    "answer_sources": (
        "the sources an earlier answer in this chat used",
        frozenset({"list_answer_sources"}),
    ),
}
# One question per group, and one retry.
_MAX_CALLS = 2


def _question(purpose: str) -> NoulQuestion:
    return NoulQuestion(instructions=(
        "Will answering the user's message likely need tools for "
        f"{purpose}? Only count what the message asks for or clearly implies."
    ))


@dataclass(frozen=True)
class ToolPreload:
    """The listed tools loaded at a run's start, and the log of the choice."""

    tools: frozenset[str] = frozenset()
    applied: bool = False
    record: dict[str, Any] = field(default_factory=dict)


async def choose_tool_preload(
    jev: Any,
    policy: JevPolicy,
    message: str,
    callable_tools: Collection[str],
    *,
    pasted_text_spans: list | None = None,
) -> ToolPreload | None:
    """The groups of listed tools this message will likely need.

    None when the capability is off. Only groups with a tool this run may
    call are asked about, and only those tools are loaded.
    """

    if policy.tool_preload_mode == "disabled":
        return None
    words = users_own_words(message, pasted_text_spans)
    record: dict[str, Any] = {"mode": policy.tool_preload_mode}
    callable_names = set(callable_tools)
    groups = {
        key: (purpose, tools & callable_names)
        for key, (purpose, tools) in TOOL_GROUPS.items()
        if tools & callable_names
    }
    if not words or not groups:
        return _done(ToolPreload(record={
            **record, "reason": "no_words" if not words else "no_groups",
        }))
    budget = JevWorkBudget(
        max_calls=min(_MAX_CALLS, policy.max_calls_per_window),
        max_elapsed_seconds=min(
            policy.tool_preload_seconds, policy.max_elapsed_seconds_per_window
        ),
    )
    result = await jev.evaluate(
        state={
            "task": "A user sent this message to an assistant that searches their "
                    "notes and the web, and has tools for other work.",
            "message": words,
        },
        questions={key: _question(purpose) for key, (purpose, _) in groups.items()},
        capability="tool_preload", policy=policy, work_budget=budget,
    )
    if result.outcome != "available" or result.response is None:
        return _done(ToolPreload(record={
            **record, "reason": f"unavailable:{result.reason}",
        }))
    scores = {
        key: answer.noul
        for key in groups
        if isinstance(answer := result.response.answers.get(key), NoulAnswer)
    }
    chosen = sorted(key for key, noul in scores.items() if noul >= policy.tool_preload_min_noul)
    tools = frozenset(name for key in chosen for name in groups[key][1])
    applied = policy.tool_preload_mode == "active" and bool(tools)
    return _done(ToolPreload(
        tools=tools if applied else frozenset(),
        applied=applied,
        record={
            **record, "scores": scores, "groups": chosen,
            "reason": "applied" if applied else (
                "observed" if policy.tool_preload_mode == "observe" else "none_needed"
            ),
        },
    ))


def _done(choice: ToolPreload) -> ToolPreload:
    logger.info(
        "Tool preload (%s): %s; groups %s.",
        choice.record.get("mode"), choice.record.get("reason"),
        ",".join(choice.record.get("groups") or ()) or "none",
    )
    return choice


__all__ = ["TOOL_GROUPS", "ToolPreload", "choose_tool_preload"]
