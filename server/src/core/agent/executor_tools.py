"""Tool execution of AgentExecutor: which tools a step may call, and running the calls it makes."""
from __future__ import annotations

import asyncio
import re
import uuid
from dataclasses import dataclass, field
from enum import StrEnum
from typing import AsyncGenerator, Dict, List, Optional

from loguru import logger

from common.exceptions import (
    AgentBrainConflictError,
    ToolExecutionError,
    WorkspaceConflictError,
)
from common.schema.agent.stream import (
    StreamToolCall,
)
from common.utils.events import emit
from common.utils.json_utils import safe_json_loads
from core.agent.notebook import NotebookApplyResult
from core.agent.run import AgentRun
from core.agent.sources.tool_results import capture_tool_source_candidates
from core.agent.tool_events import RESULTS, stream_tool_calls
from core.agent.tool_references import localize_agent_tool_result
from core.agent.tool_runtime import execute_tool, summarize_result
from core.agent.tools.registry import (
    get_tool_definition,
    is_always_shown,
)


class _AgentPhase(StrEnum):
    PLAN = "PLAN"
    EXECUTE = "EXECUTE"
    SYNTHESIZE = "SYNTHESIZE"


@dataclass
class _ToolCall:
    """Temporary parsed call state owned by the executor loop."""

    name: str
    args: Dict = field(default_factory=dict)
    thinking: Optional[str] = None
    call_id: str = field(default_factory=lambda: str(uuid.uuid4()))


def _add_episode_feedback(
    ctx: AgentRun, tool_name: str, result: Dict, model_result: Dict
) -> None:
    """Tell the model how many returned Episodes are new to this run."""

    new = ctx.note_episode_results(tool_name, result)
    if new is not None and isinstance(model_result, dict):
        model_result["episode_feedback"] = {"new": new}


def _local_reference_type(tool_name: str) -> str:
    if tool_name in {"read_episode_messages", "propose_entity_merge"}:
        return "episode"
    if tool_name in {"get_project_document_info", "read_project_document"}:
        return "document"
    if tool_name in {
        "list_project_documents",
        "search_project_documents",
    }:
        return "folder"
    return "tool_argument"


def _model_tool_error(failure: Exception, message: str) -> str:
    """Return the error text the model sees for one failed tool call.

    A Brain conflict gets its own message, which says how to redo the write,
    plus the current revision. Only the model gets these: the tool_error
    stream event keeps the plain message.
    """

    if not isinstance(failure, AgentBrainConflictError):
        return message
    revision = failure.details.get("current_revision")
    if isinstance(revision, int) and not isinstance(revision, bool):
        return f"{failure.message} Current revision: {revision}."
    return failure.message


def _notebook_rejection_feedback(
    admission: NotebookApplyResult,
) -> tuple[str, Dict]:
    """Build the bounded model result for evidence the notebook rejected."""

    reason = admission.reason or "not_admitted"
    if reason == "capacity":
        message = (
            "Result was not added to the run notebook because it exceeds the "
            "evidence capacity. Try a narrower query or read a smaller document "
            "or web range."
        )
    else:
        message = (
            "Result was not added to the run notebook. Narrow the request before "
            "trying again."
        )
    return message, {
        "data": [],
        "notebook_admission": {
            "accepted": False,
            "changed": admission.changed,
            "reason": reason,
            "message": message,
        },
    }


class ToolExecution:
    """Tool execution of AgentExecutor: which tools a step may call, and running the calls it makes."""

    def _tool_schemas_for_phase(self, phase: _AgentPhase) -> list[dict]:
        """Return the model-visible tools for one executor phase.

        A tiered run shows only its always-shown and loaded tools in full;
        the others it may call are listed in the runtime instructions.
        """

        callable_schemas = self._callable_tool_schemas(phase)
        if not self._tiered(phase):
            return callable_schemas
        return [
            schema for schema in callable_schemas
            if is_always_shown(name := schema["function"]["name"])
            or name in self.ctx.loaded_tools
        ]

    def _tiered(self, phase: _AgentPhase) -> bool:
        return bool(getattr(self.ctx, "tiered_tools", False)) and phase is not _AgentPhase.SYNTHESIZE

    def _load_called_tools(self, tool_calls: List[_ToolCall], phase: _AgentPhase) -> None:
        """A listed tool the agent called without loading it stays shown."""

        if self._tiered(phase):
            self.ctx.loaded_tools.update(
                call.name for call in tool_calls if not is_always_shown(call.name)
            )

    def _load_hinted_tools(self, phase: _AgentPhase) -> None:
        """A listed tool the notebook suggests as a next step stays shown: a
        step told to call get_entity_relationships must be able to."""

        if not self._tiered(phase):
            return
        hints = getattr(getattr(self.ctx, "notebook", None), "possible_next_steps", None) or []
        callable_names = {
            schema["function"]["name"] for schema in self._callable_tool_schemas(phase)
        }
        for hint in hints:
            name = hint.get("tool") if isinstance(hint, dict) else None
            if name in callable_names and not is_always_shown(name):
                self.ctx.loaded_tools.add(name)

    def _callable_tool_schemas(self, phase: _AgentPhase) -> list[dict]:
        """Return the tools a step of this phase may call."""

        if phase is not _AgentPhase.SYNTHESIZE:
            if (
                phase is _AgentPhase.PLAN
                and self.ctx.research_profile.mode != "normal"
                and not self.ctx.research_subquestions
            ):
                return [
                    schema
                    for schema in self.ctx.tool_runtime.schemas
                    if schema["function"]["name"]
                    in {"request_clarification", "set_research_plan"}
                ]
            return [
                schema
                for schema in self.ctx.tool_runtime.schemas
                if schema["function"]["name"] != "set_research_plan"
            ]
        return [
            schema
            for schema in self.ctx.tool_runtime.schemas
            if (definition := get_tool_definition(schema["function"]["name"]))
            is not None
            and definition.executor_protocol
            and schema["function"]["name"] != "set_research_plan"
        ]

    def _validate_tool_call_batch(
        self,
        tool_calls: List[_ToolCall],
        phase: _AgentPhase,
    ) -> str | None:
        """Reject provider calls outside this phase before any dispatch state changes."""

        allowed_names = {
            schema["function"]["name"] for schema in self._callable_tool_schemas(phase)
        }
        call_ids = [call.call_id for call in tool_calls]
        if len(call_ids) != len(set(call_ids)):
            return "Returned tool calls contain duplicate correlation IDs."
        has_terminal_protocol = False
        for call in tool_calls:
            definition = get_tool_definition(call.name)
            if definition is None or call.name not in allowed_names:
                return f"Returned tool is not allowed during {phase.value}."
            if call.args.get("_parse_error"):
                return "Returned tool call contains invalid arguments."
            has_terminal_protocol = (
                has_terminal_protocol or definition.executor_protocol
            )

        if has_terminal_protocol and len(tool_calls) != 1:
            return "Terminal protocol tools must be called alone."
        return None

    def _parse_tool_calls(
        self,
        calls: List[StreamToolCall],
        content: str,
    ) -> List[_ToolCall]:
        thinking = content.strip() or None
        return [
            _ToolCall(
                name=call["name"],
                args=self._safe_parse_args(call.get("arguments", "{}")),
                thinking=thinking,
                call_id=str(call.get("id") or uuid.uuid4()),
            )
            for call in calls
        ]

    @staticmethod
    def _safe_parse_args(json_str: str) -> Dict:
        """Parse tool arguments from JSON string with LLM formatting fixups."""
        # Try standard JSON
        parsed = safe_json_loads(json_str)
        if isinstance(parsed, dict):
            return parsed

        # Try to fix common LLM formatting issues (trailing commas, missing quotes)
        cleaned = json_str.strip()
        cleaned = re.sub(r",\s*([\]}])", r"\1", cleaned)

        parsed_clean = safe_json_loads(cleaned)
        if isinstance(parsed_clean, dict):
            return parsed_clean

        logger.warning("Failed to parse tool arguments")
        return {"_parse_error": True}

    async def _execute_tools(
        self, tool_calls: List[_ToolCall], results_out: List[Dict]
    ) -> AsyncGenerator[Dict, None]:
        """Execute explicitly safe reads concurrently; keep other batches ordered."""

        if len(tool_calls) > 1 and all(
            (definition := get_tool_definition(call.name)) is not None
            and definition.parallel_safe
            and not definition.executor_protocol
            for call in tool_calls
        ):
            async for event in self._execute_parallel_tools(tool_calls, results_out):
                yield event
            return
        async for event in self._execute_tools_sequential(tool_calls, results_out):
            yield event

    async def _execute_tools_sequential(
        self, tool_calls: List[_ToolCall], results_out: List[Dict]
    ) -> AsyncGenerator[Dict, None]:
        """Execute a batch in model-request order."""

        if self.ctx.call_count >= self.ctx.limits.max_calls:
            err_msg = f"Global call limit reached ({self.ctx.limits.max_calls})"
            results_out.append({"tool": "all", "error": err_msg})
            for skipped in tool_calls:
                self._capture_tool(skipped, skipped=err_msg)
            yield {
                "event": "tool_error",
                "data": {
                    "tool": "all",
                    "error": err_msg,
                    "call_id": self._global_limit_call_id(),
                },
            }
            return

        for call in tool_calls:
            if self.ctx.call_count >= self.ctx.limits.max_calls:
                err_msg = f"Global call limit reached ({self.ctx.limits.max_calls})"
                results_out.append({"tool": "all", "error": err_msg})
                for skipped in tool_calls[tool_calls.index(call):]:
                    self._capture_tool(skipped, skipped=err_msg)
                yield {
                    "event": "tool_error",
                    "data": {
                        "tool": "all",
                        "error": err_msg,
                        "call_id": self._global_limit_call_id(),
                    },
                }
                return

            yield {
                "event": "tool_start",
                "data": {
                    "tool": call.name,
                    "args": call.args,
                    "thinking": call.thinking,
                    "call_id": call.call_id,
                },
            }

            try:
                if self.ctx.tool_limit_reached(call.name):
                    error_message = f"Tool '{call.name}' has reached its call limit"
                    self._capture_tool(call, skipped=error_message)
                    self.ctx.note_nonfatal_error(error_message)
                    results_out.append({"tool": call.name, "error": error_message})
                    yield {
                        "event": "tool_error",
                        "data": {
                            "tool": call.name,
                            "error": f"Call limit reached for {call.name}",
                            "call_id": call.call_id,
                        },
                    }
                    continue

                if self.ctx.is_duplicate(call.name, call.args):
                    error_message = (
                        f"Duplicate call to '{call.name}' with same arguments: it "
                        "already ran in this run, and its result is in the notebook "
                        "or it found nothing. Use a different tool or "
                        "query, or answer with submit_answer."
                    )
                    self._capture_tool(call, skipped=error_message)
                    self.ctx.note_nonfatal_error(error_message)
                    results_out.append({"tool": call.name, "error": error_message})
                    yield {
                        "event": "tool_error",
                        "data": {
                            "tool": call.name,
                            "error": "Duplicate call skipped",
                            "call_id": call.call_id,
                        },
                    }
                    continue

                self.ctx.record_tool_call(call.name, call.args)

                async def invoke(call=call):
                    async with asyncio.timeout(self._timeout_for_call(call)):
                        return await execute_tool(self.tools, call.name, call.args)

                # Close the stream on every exit so a stopped run cancels the
                # tool now instead of waiting for the generator finalizer.
                tool_stream = stream_tool_calls([(call.call_id, call.name, invoke)])
                try:
                    async for item in tool_stream:
                        if item["event"] != RESULTS:
                            yield item
                            continue
                        result = item["data"][0]
                finally:
                    await tool_stream.aclose()
                if isinstance(result, Exception):
                    raise result

                # Keep the untouched backend result in the canonical notebook.
                # Localization is a model-facing projection and must happen only
                # after accumulation so compact handles cannot erase references.
                admission = self.ctx.accumulate_tool_result(call.name, result)
                self._capture_tool(call, result=result, admitted=admission.accepted)
                if not admission.accepted:
                    feedback, model_result = _notebook_rejection_feedback(admission)
                    self.ctx.note_nonfatal_error(feedback)
                    results_out.append({"tool": call.name, "result": model_result})
                    yield {
                        "event": "tool_end",
                        "data": {
                            "tool": call.name,
                            "result": feedback,
                            "call_id": call.call_id,
                        },
                    }
                    continue

                self.ctx.note_admitted_call(call.name, call.call_id, call.args, admission)
                self.ctx.record_sources(
                    capture_tool_source_candidates(self.ctx, call, result)
                )
                summary, _ = summarize_result(call.name, result)
                model_result = localize_agent_tool_result(self.ctx, call.name, result)
                _add_episode_feedback(self.ctx, call.name, result, model_result)
                self.ctx.record_tool_success()
                results_out.append({"tool": call.name, "result": model_result})

                yield {
                    "event": "tool_end",
                    "data": {
                        "tool": call.name,
                        "result": summary,
                        "call_id": call.call_id,
                    },
                }

            except Exception as exc:
                failure = await self._normalize_tool_failure(call, exc)
                self._capture_tool(call, error=exc)
                results_out.append(
                    {
                        "tool": call.name,
                        "error": _model_tool_error(exc, failure["error"]),
                    }
                )
                yield {"event": "tool_error", "data": failure}

    async def _execute_parallel_tools(
        self, tool_calls: List[_ToolCall], results_out: List[Dict]
    ) -> AsyncGenerator[Dict, None]:
        """Run a validated safe batch, then admit results in request order."""

        signatures: set[tuple[str, str]] = set()
        pending_counts: dict[str, int] = {}
        reservable = self.ctx.call_count + len(tool_calls) <= self.ctx.limits.max_calls
        for call in tool_calls:
            signature = (
                call.name,
                str(sorted(call.args.items())),
            )
            pending_counts[call.name] = pending_counts.get(call.name, 0) + 1
            limit = self.ctx.limits.get_tool_limit(
                call.name, self.ctx.limits.max_calls
            )
            reservable = reservable and not self.ctx.is_duplicate(
                call.name, call.args
            )
            reservable = reservable and signature not in signatures
            reservable = reservable and (
                self.ctx.tool_call_counts.get(call.name, 0)
                + pending_counts[call.name]
                <= limit
            )
            signatures.add(signature)
        if not reservable:
            async for event in self._execute_tools_sequential(
                tool_calls, results_out
            ):
                yield event
            return

        for call in tool_calls:
            self.ctx.record_tool_call(call.name, call.args)
            yield {
                "event": "tool_start",
                "data": {
                    "tool": call.name,
                    "args": call.args,
                    "thinking": call.thinking,
                    "call_id": call.call_id,
                },
            }

        def invoker(call: _ToolCall):
            async def invoke():
                async with asyncio.timeout(self._timeout_for_call(call)):
                    return await execute_tool(self.tools, call.name, call.args)
            return invoke

        outcomes: list = []
        tool_stream = stream_tool_calls(
            [(call.call_id, call.name, invoker(call)) for call in tool_calls]
        )
        try:
            async for item in tool_stream:
                if item["event"] == RESULTS:
                    outcomes = item["data"]
                else:
                    yield item
        finally:
            await tool_stream.aclose()

        for call, outcome in zip(tool_calls, outcomes, strict=True):
            if isinstance(outcome, Exception):
                self._capture_tool(call, error=outcome)
                failure = await self._normalize_tool_failure(call, outcome)
                results_out.append(
                    {
                        "tool": call.name,
                        "error": _model_tool_error(outcome, failure["error"]),
                    }
                )
                yield {"event": "tool_error", "data": failure}
                continue

            # Same failure handling as the sequential path: one result that
            # cannot be admitted must not abort the whole run.
            try:
                admission = self.ctx.accumulate_tool_result(call.name, outcome)
                self._capture_tool(call, result=outcome, admitted=admission.accepted)
                if not admission.accepted:
                    feedback, model_result = _notebook_rejection_feedback(admission)
                    self.ctx.note_nonfatal_error(feedback)
                    results_out.append({"tool": call.name, "result": model_result})
                    yield {
                        "event": "tool_end",
                        "data": {
                            "tool": call.name,
                            "result": feedback,
                            "call_id": call.call_id,
                        },
                    }
                    continue
                self.ctx.note_admitted_call(call.name, call.call_id, call.args, admission)
                self.ctx.record_sources(
                    capture_tool_source_candidates(self.ctx, call, outcome)
                )
                summary, _ = summarize_result(call.name, outcome)
                model_result = localize_agent_tool_result(
                    self.ctx, call.name, outcome
                )
                _add_episode_feedback(self.ctx, call.name, outcome, model_result)
                self.ctx.record_tool_success()
                results_out.append({"tool": call.name, "result": model_result})
                yield {
                    "event": "tool_end",
                    "data": {
                        "tool": call.name,
                        "result": summary,
                        "call_id": call.call_id,
                    },
                }
            except Exception as exc:
                failure = await self._normalize_tool_failure(call, exc)
                self._capture_tool(call, error=exc)
                results_out.append(
                    {
                        "tool": call.name,
                        "error": _model_tool_error(exc, failure["error"]),
                    }
                )
                yield {"event": "tool_error", "data": failure}

    def _timeout_for_call(self, call: _ToolCall) -> float:
        if call.name not in {"run_workspace_command", "run_approved_command"}:
            return self.ctx.limits.tool_timeout
        seconds = call.args.get("timeout_seconds", 300)
        if not isinstance(seconds, int) or isinstance(seconds, bool) or not 1 <= seconds <= 900:
            return self.ctx.limits.tool_timeout
        approval_seconds = 120 if call.name == "run_approved_command" else 0
        return max(self.ctx.limits.tool_timeout, approval_seconds + seconds + 15)

    async def _normalize_tool_failure(
        self,
        call: _ToolCall,
        failure: Exception,
    ) -> dict[str, object]:
        """Give one tool failure the same contract in every execution mode."""

        code = "tool_failed"
        retryable = False
        if isinstance(failure, TimeoutError):
            message = (
                "Tool execution timed out after "
                f"{self._timeout_for_call(call):g} seconds"
            )
            retryable = True
            logger.warning("Tool {}: {}", call.name, message)
            self.ctx.record_error(message)
        elif isinstance(failure, AgentBrainConflictError):
            message = "Brain changed before the operation could be applied"
            code = "workspace_conflict"
            self.ctx.note_nonfatal_error(_model_tool_error(failure, message))
            # The recovery re-reads the Brain; without this, that read is
            # skipped as a duplicate of the one the stale write was based on.
            self.ctx.forget_tool_call("read_agent_brain", {})
        elif isinstance(failure, WorkspaceConflictError):
            message = "Workspace changed before the operation could be applied"
            code = "workspace_conflict"
            self.ctx.note_nonfatal_error(message)
        elif isinstance(failure, ToolExecutionError):
            message = failure.message
            retryable = failure.retryable
            if failure.details.get("reason") == "local_reference_invalid":
                await emit(
                    self.ctx.session_id,
                    "agent",
                    "local_reference_resolution_failed",
                    {
                        "pipeline": "agent_tool_loop",
                        "reference_type": _local_reference_type(call.name),
                        "reason": "unknown_or_wrong_type",
                    },
                )
            if failure.details.get("nonfatal"):
                # Feedback such as a rejected quote: shown to the model, but it
                # does not count toward ending the run.
                self.ctx.note_nonfatal_error(message)
            else:
                self.ctx.record_error(message)
        else:
            message = "Internal tool failure"
            logger.exception(
                "Tool {} unexpected failure: {}",
                call.name,
                failure,
            )
            self.ctx.record_error(message)

        if retryable:
            # Otherwise the identical retry the error invites is skipped as a
            # duplicate call.
            self.ctx.forget_tool_call(call.name, call.args)

        return {
            "tool": call.name,
            "error": message,
            "call_id": call.call_id,
            "code": code,
            "retryable": retryable,
        }

    def _global_limit_call_id(self) -> str:
        """Return a stable synthetic ID for a run-level, non-tool-specific limit."""

        return f"{self.ctx.run_id or 'agent'}:global-call-limit"
