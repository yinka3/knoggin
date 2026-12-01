"""Source-reference extraction from successful agent tool results."""

from __future__ import annotations

from typing import TYPE_CHECKING, Mapping

from loguru import logger

from common.schema.source.references import SourceReferenceCandidate

if TYPE_CHECKING:
    from core.agent.executor import _ToolCall
    from core.agent.run import AgentRun


_TOOL_SOURCE_ENCOUNTERS = {
    "search_project_documents": "document_search",
    "read_project_document": "document_read",
    "search_web": "web_search",
    "search_news": "news_search",
    "read_web_page": "web_read",
    "read_project_file": "file_read",
    "grep_project_files": "file_search",
    "run_workspace_command": "command_run",
    "run_approved_command": "command_run",
}


def _result_items(data) -> list:
    """The items of a result that may carry source context, in result order.

    Most tools return a list of items. A file read or a command returns one
    object, and a file search returns an object whose matches are the items.
    """

    if isinstance(data, list):
        return data
    if isinstance(data, Mapping):
        matches = data.get("matches")
        return [data, *matches] if isinstance(matches, list) else [data]
    return []


def capture_tool_source_candidates(
    ctx: AgentRun,
    call: _ToolCall,
    result: Mapping,
) -> list[SourceReferenceCandidate]:
    """Build candidates from a tool result already admitted to the notebook.

    The raw backend result is intentionally consumed here, before model-facing
    result localization removes ``source_context``. Invalid or incomplete tool
    items are not sources and must not turn an otherwise successful tool call
    into an agent failure. This function has no recording side effect: the
    executor calls it only after the matching notebook admission succeeds.
    """

    encounter_kind = _TOOL_SOURCE_ENCOUNTERS.get(call.name)
    if encounter_kind is None or not call.call_id:
        return []

    candidates = []
    for result_position, item in enumerate(_result_items(result.get("data"))):
        if not isinstance(item, Mapping):
            continue
        source_context = item.get("source_context")
        if not isinstance(source_context, Mapping):
            continue
        try:
            candidate = SourceReferenceCandidate.model_validate(
                {
                    **source_context,
                    "project_id": ctx.project_id,
                    "session_id": ctx.session_id,
                    "encounter_kind": encounter_kind,
                    "agent_run_id": ctx.run_id,
                    "tool_call_id": call.call_id,
                    "result_position": result_position,
                }
            )
        except ValueError as exc:
            logger.warning(
                "Ignoring invalid source context from {} result {}: {}",
                call.name,
                result_position,
                exc,
            )
            continue
        candidates.append(candidate)
    return candidates
