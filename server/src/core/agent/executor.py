from __future__ import annotations

import asyncio
import json
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, AsyncGenerator, Dict, List, Optional
from zoneinfo import ZoneInfo

from loguru import logger

from common.exceptions import (
    AgentBrainConflictError,
    ConfigurationError,
    LLMBudgetExceededError,
    LLMError,
    ToolExecutionError,
    WorkspaceConflictError,
)
from common.schema.agent.stream import (
    AgentExecutionEvent,
    ErrorEvent,
    InternalAgentStreamEvent,
    ResponseEvent,
    StreamToolCall,
    StreamUsage,
)
from common.schema.artifacts import (
    ArtifactDraft,
    default_artifact_from_answer,
)
from common.schema.source.references import SourceReferenceCandidate
from common.utils.diagnostic_context import diagnostic_scope
from common.utils.events import emit
from common.utils.json_utils import safe_json_loads
from common.utils.time_utils import get_now, user_zone, zone_name
from core.agent.answer_citations import recover_citations
from core.agent.brain_outcomes import derive_outcome
from core.agent.brain_store import BrainStore
from core.agent.formatters import (
    format_document_focus_context,
    format_documents_context,
)
from core.agent.notebook import NotebookApplyResult, RunNotebook
from core.agent.notebook_visibility import describe_calls
from core.agent.prompt_budget import (
    PromptBudgetExceeded,
    allocate_memory,
    token_count,
    trim_to_tokens,
)
from core.agent.prompt_context import (
    _enabled_tools,
    build_evidence_context,
    build_user_message,
    format_conversation_history,
)
from core.agent.reply_scaffolding import strip_reply_scaffolding
from core.agent.run import AgentRun
from core.agent.run_capture import RunCapture
from core.agent.sources.tool_results import capture_tool_source_candidates
from core.agent.system_prompt import (
    get_agent_prompt_parts,
    get_fallback_summary_prompt,
)
from core.agent.tool_events import RESULTS, stream_tool_calls
from core.agent.tool_references import localize_agent_tool_result
from core.agent.tool_runtime import execute_tool, summarize_result
from core.agent.tools.findings import findings_table
from core.agent.tools.registry import (
    Tools,
    get_runtime_instructions,
    get_tool_definition,
    install_tool_runtime,
    is_always_shown,
    tiered_runtime_instructions,
)
from core.agent.working_memory import select_working_memory
from core.knowledge.context.render import render_context_model_input
from core.project.open_loops import OpenLoopStore
from core.project.salience import SalienceStore, cited_targets, focus_text
from infrastructure.llm_client import LLMService

PUBLIC_AGENT_FAILURE_MESSAGE = (
    "The agent couldn't complete this request. Please try again."
)


class _AgentPhase(StrEnum):
    PLAN = "PLAN"
    EXECUTE = "EXECUTE"
    SYNTHESIZE = "SYNTHESIZE"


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


def _add_episode_feedback(
    ctx: AgentRun, tool_name: str, result: Dict, model_result: Dict
) -> None:
    """Tell the model how many returned Episodes are new to this run."""

    new = ctx.note_episode_results(tool_name, result)
    if new is not None and isinstance(model_result, dict):
        model_result["episode_feedback"] = {"new": new}


def _result_has_notebook_rejection(result: Dict) -> bool:
    """Whether an executor result requires an immediate evidence replan."""

    model_result = result.get("result")
    if not isinstance(model_result, dict):
        return False
    admission = model_result.get("notebook_admission")
    return isinstance(admission, dict) and admission.get("accepted") is False


@dataclass
class _ToolCall:
    """Temporary parsed call state owned by the executor loop."""

    name: str
    args: Dict = field(default_factory=dict)
    thinking: Optional[str] = None
    call_id: str = field(default_factory=lambda: str(uuid.uuid4()))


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


# Where each search tool looks, for telling the user what a run searched.
_SEARCHED_PLACES = {
    "search_knowledge_messages": "your messages",
    "search_episodes": "past conversations",
    "read_recent_episodes": "recent conversations",
    "search_project_documents": "the project's documents",
    "search_knowledge_entities": "the people and things I know about",
    "load_project_topic_context": "the project's Context",
    "list_project_files": "the project's files",
    "search_web": "the web",
    "search_news": "the news",
}
_MAX_PLACES = 4
_MAX_TERMS = 2
_TERM_CHARS = 60


def found_nothing_message(previous_calls) -> str:
    """What to tell the user when a run ran out of steps having found nothing.

    Names the places searched and the search terms, so the user can say where
    else to look or what it is called, instead of only being asked to
    rephrase.
    """

    terms: Dict[str, List[str]] = {}
    for name, raw_args in previous_calls:
        if name not in _SEARCHED_PLACES:
            continue
        try:
            args = json.loads(raw_args)
        except (TypeError, ValueError):
            args = {}
        found = terms.setdefault(name, [])
        value = args.get("query") if isinstance(args, dict) else None
        if not isinstance(value, str) and isinstance(args, dict):
            topics = args.get("topics")
            value = ", ".join(t for t in topics if isinstance(t, str)) if isinstance(topics, list) else None
        value = " ".join(value.split()) if isinstance(value, str) else ""
        if value and value not in found:
            found.append(value)
    places = []
    for name, place in _SEARCHED_PLACES.items():
        if name not in terms:
            continue
        quoted = [
            '"' + (term if len(term) <= _TERM_CHARS else term[:_TERM_CHARS].rstrip() + "...") + '"'
            for term in sorted(terms[name])[:_MAX_TERMS]
        ]
        places.append(f"{place} for {' and '.join(quoted)}" if quoted else place)
    places = places[:_MAX_PLACES]
    if not places:
        return (
            "I couldn't get to an answer: I ran out of steps before I found "
            "anything to go on. Could you ask again, perhaps with a name or a "
            "place to look?"
        )
    listed = places[0] if len(places) == 1 else f"{', '.join(places[:-1])} and {places[-1]}"
    return (
        f"I couldn't find anything on this. I searched {listed}, and nothing "
        "relevant came up. Is it under another name, or is there somewhere "
        "else I should look?"
    )


class AgentExecutor:
    """
    Handles the reasoning loop, tool execution, and evidence gathering for an agent run.
    """

    def __init__(
        self,
        ctx: AgentRun,
        llm: LLMService,
        tools: Tools,
        *,
        on_successful_completion: Callable[[str], Awaitable[object]] | None = None,
        aac_budget: object | None = None,
        take_steer: Callable[[], Awaitable[dict | None]] | None = None,
        capture: RunCapture | None = None,
        visibility: Any | None = None,
    ):
        self.ctx = ctx
        self.llm = llm
        self.tools = tools
        # Community discussion is not the user's own run to replay.
        self._capture = None if ctx.is_community else capture
        # What the current step's model call returned, and the steers applied
        # before it, for the capture.
        self._step_output: dict | None = None
        self._capture_steers: list[str] = []
        self._captured_calls: set[str] = set()
        # Per-question notebook visibility (NotebookVisibility), when the run
        # has it: this step's level per record, and the agent's last calls.
        self._visibility = (
            visibility if visibility is not None and ctx.notebook_visibility else None
        )
        self._visibility_levels: dict[str, str] | None = None
        self._visibility_intent = ""
        self._on_successful_completion = on_successful_completion
        self._aac_budget = aac_budget
        self._take_steer = take_steer
        # The current step answered in plain text, not through submit_answer;
        # and whether the answer last submitted came that way.
        self._plain_reply = False
        self._answer_was_plain = False
        # The answer last submitted cited nothing that resolved: no notebook
        # reference and no Brain line. Its citations are recovered like a
        # plain reply's.
        self._answer_cited_nothing = False
        # Whether an answer was turned back for ignoring a domain lesson, and
        # whether the answer is the fallback summary written after the steps
        # ran out, and whether a clarification that asked nothing was refused.
        self._lesson_turned_back = False
        self._answer_was_fallback = False
        self._clarification_refused = False
        # The answer text whose citations were already recovered, so a held
        # plain reply that is accepted is not recovered twice.
        self._recovered_for: str | None = None
        token_counter = getattr(llm, "count_tokens", None)
        if callable(token_counter):
            ctx.notebook.set_token_counter(token_counter)
        install_tool_runtime(
            tools,
            ctx.tool_runtime,
            ctx.short_uuid_references,
        )
        tools.run_notebook = ctx.notebook
        tools.agent_run = ctx
        for candidate in ctx.initial_source_candidates:
            ctx.record_source(candidate)

    async def execute(
        self,
        user_timezone: Optional[str] = None,
    ) -> AsyncGenerator[AgentExecutionEvent, None]:
        """Run one execution from the policy captured on ``AgentRun``."""

        scope = {
            "user_name": self.ctx.user_name,
            "project_id": self.ctx.project_id,
            "session_id": self.ctx.session_id,
            "agent_run_id": self.ctx.run_id,
        }
        run = self._execute_run(user_timezone=user_timezone)
        terminal: dict | None = None
        try:
            while True:
                # A stream can be closed by a different task after yielding.
                # Keep each ContextVar token within one generator step.
                with diagnostic_scope(**scope):
                    try:
                        event = await anext(run)
                    except StopAsyncIteration:
                        break
                if event["event"] in ("response", "clarification", "error"):
                    terminal = event
                yield event
        finally:
            try:
                with diagnostic_scope(**scope):
                    await run.aclose()
                    await self._finish_capture(terminal)
            finally:
                self.ctx.release()

    async def _execute_run(
        self,
        user_timezone: Optional[str] = None,
    ) -> AsyncGenerator[AgentExecutionEvent, None]:
        """Runs the reasoning loop and yields events."""

        # Prepare environment
        tz = ZoneInfo(user_timezone) if user_timezone else user_zone()
        self.ctx.time_zone = tz
        current_time = get_now().astimezone(tz).strftime("%Y-%m-%d %H:%M %Z")

        document_focus_context = format_document_focus_context(
            getattr(self.tools, "document_focus", None),
            getattr(self.ctx, "document_selection_context", None),
        )
        project_brief = ""
        project_context = ""
        documents_context = ""
        await self._load_open_loops()
        await self._load_project_focus()
        await self._load_working_memory()
        await self._start_capture(current_time, zone_name(tz), document_focus_context)

        last_result = None

        # The executor, not the model, owns phase transitions.
        needs_replan = False
        needs_final_synthesis = False
        # The answer submitted before synthesis was scheduled. Synthesis only
        # improves it; if that pass fails, this answer is still the result.
        synthesis_draft: tuple[str, ArtifactDraft | None] | None = None
        needs_deep_research_gap_review = self.ctx.needs_deep_research_gap_review()

        while (
            self.ctx.attempt_count < self.ctx.limits.max_attempts
            or needs_final_synthesis
            or needs_deep_research_gap_review
        ):
            if self.ctx.consecutive_errors >= self.ctx.limits.max_consecutive_errors:
                yield self._terminal_error()
                return

            is_final_synthesis = needs_final_synthesis
            is_deep_research_gap_review = False
            if is_final_synthesis:
                if not self.ctx.begin_final_synthesis_attempt():
                    break
                phase = _AgentPhase.SYNTHESIZE
                current_model = self.ctx.model or self.llm.agent_model
                current_reasoning = self._reasoning("high")
                logger.info("AgentExecutor: synthesizing the final response.")
            elif needs_deep_research_gap_review:
                if not self.ctx.begin_deep_research_gap_review():
                    break
                phase = _AgentPhase.PLAN
                current_model = self.ctx.model or self.llm.agent_model
                current_reasoning = self._reasoning("high")
                is_deep_research_gap_review = True
                logger.info("AgentExecutor: reviewing deep-research evidence gaps.")
            elif not self.ctx.begin_attempt():
                break
            elif self.ctx.attempt_count == 1 or needs_replan:
                phase = _AgentPhase.PLAN
                current_model = self.ctx.model or self.llm.agent_model
                current_reasoning = self._reasoning("high")
                if needs_replan:
                    logger.info("AgentExecutor: replanning after an insufficient step.")
            else:
                phase = _AgentPhase.EXECUTE
                # One model per run: provider caches are per model, so
                # switching models between steps restarts the prompt cache.
                current_model = self.ctx.model or self.llm.agent_model
                current_reasoning = self._reasoning("medium")

            # Reset flags so a successful retrieval defaults back to execution.
            needs_replan = False
            needs_final_synthesis = False
            needs_deep_research_gap_review = False

            (
                project_brief,
                project_context,
                documents_context,
            ) = await self._ensure_project_briefing()

            # Monitoring/Emits
            await self._emit_llm_call(current_model, current_reasoning)

            if self._take_steer is not None:
                # A bounded queue can accumulate while the preceding model call runs.
                for _ in range(5):
                    steer = await self._take_steer()
                    if steer is None:
                        break
                    self.ctx.user_query += "\n\n**User instruction during this run:** " + steer["instruction"]
                    self._capture_steers.append(steer["instruction"])
                    yield {"event": "steer_applied", "data": {"steer_id": steer["steer_id"]}}

            visibility_report = await self._score_visibility(phase)
            self._load_hinted_tools(phase)
            self._capture_step(
                phase, current_model, current_reasoning,
                gap_review=is_deep_research_gap_review,
                synthesis=is_final_synthesis,
                briefing=(project_brief, project_context, documents_context),
                visibility=visibility_report,
            )

            # Call LLM for this step
            pending_tool_calls: List[_ToolCall] = []
            step_failed = False
            step_completed = False
            # While a shown lesson can still turn the answer back, the step's
            # text is held until it is known not to be a rejected plain reply.
            held_tokens: list | None = [] if self._lesson_turn_back_open(phase) else None

            async for event in self._step(
                current_time,
                current_model,
                current_reasoning,
                phase,
                documents_context,
                document_focus_context,
                last_result,
                project_brief=project_brief,
                project_context=project_context,
                gap_review=is_deep_research_gap_review,
            ):
                event_type = event["event"]
                data = event["data"]
                self._capture_step_event(event_type, data)

                if event_type == "token" and held_tokens is not None:
                    held_tokens.append(event)
                    continue
                if event_type in ("token", "thinking"):
                    yield event
                    continue

                if event_type == "tool_calls":
                    if held_tokens and not self._plain_reply:
                        # Real tool calls: the text before them was no answer.
                        for token in held_tokens:
                            yield token
                        held_tokens.clear()
                    pending_tool_calls.extend(
                        self._parse_tool_calls(
                            data["calls"],
                            data["content"],
                        )
                    )
                    continue

                if event_type == "step_error":
                    self._accumulate_usage(data.get("usage"))
                    if data.get("code") in {
                        "llm_budget_exhausted", "prompt_budget_exceeded",
                        "provider_context_limit", "model_not_configured",
                    }:
                        if is_final_synthesis and synthesis_draft is not None:
                            # Synthesis only polishes an answer already
                            # submitted; running out of budget or context for
                            # it must not throw that answer away.
                            logger.info(
                                "AgentExecutor: synthesis hit {}; keeping the submitted answer.",
                                data["code"],
                            )
                            yield await self._final_response(*synthesis_draft)
                            return
                        yield self._terminal_error(
                            code=data["code"],
                            retryable=False,
                        )
                        return
                    self._record_step_error(data["message"], data["kind"])
                    step_failed = True
                    break

                if event_type == "step_completed":
                    step_completed = True
                    self._accumulate_usage(data["usage"])
                    current_results = []

                    if not pending_tool_calls:
                        self._record_step_error(
                            "LLM step completed without tool calls",
                            "formatting",
                        )
                        step_failed = True
                        break

                    batch_error = self._validate_tool_call_batch(
                        pending_tool_calls,
                        phase,
                    )
                    if batch_error is not None:
                        self._record_step_error(batch_error, "formatting")
                        step_failed = True
                        break
                    self._load_called_tools(pending_tool_calls, phase)

                    submit = next(
                        (
                            call
                            for call in pending_tool_calls
                            if call.name == "submit_answer"
                        ),
                        None,
                    )
                    research_plan = next(
                        (
                            call
                            for call in pending_tool_calls
                            if call.name == "set_research_plan"
                        ),
                        None,
                    )
                    if research_plan:
                        plan_error = self.ctx.set_research_plan(
                            research_plan.args.get("subquestions")
                        )
                        if plan_error is not None:
                            self._record_step_error(plan_error, "research")
                            step_failed = True
                            break
                        last_result = [
                            {
                                "tool": "set_research_plan",
                                "result": {
                                    "data": [
                                        {
                                            "status": "accepted",
                                            "subquestions": list(
                                                self.ctx.research_subquestions
                                            ),
                                        }
                                    ]
                                },
                            }
                        ]
                        break
                    if submit:
                        content = submit.args.get("content", "")
                        if not isinstance(content, str) or not content.strip():
                            self._record_step_error(
                                "submit_answer requires non-empty content",
                                "formatting",
                            )
                            step_failed = True
                            break
                        if (
                            self.ctx.research_profile.mode != "normal"
                            and not self.ctx.has_grounded_investigation_evidence()
                        ):
                            self._record_step_error(
                                "Research mode requires grounded investigation "
                                "evidence before submit_answer.",
                                "research",
                            )
                            step_failed = True
                            break
                        coverage = submit.args.get("research_coverage")
                        raw_artifact = submit.args.get("artifact")
                        if isinstance(raw_artifact, dict) and "research_coverage" in raw_artifact:
                            # Measured runs nest coverage inside the artifact.
                            raw_artifact = dict(raw_artifact)
                            # Always remove it: the artifact schema forbids the
                            # key, even when top-level coverage was also given.
                            nested_coverage = raw_artifact.pop("research_coverage")
                            coverage = coverage or nested_coverage
                        if not coverage and self.ctx.findings:
                            coverage = self.ctx.coverage_from_findings()
                        coverage_error = self.ctx.validate_research_coverage(coverage)
                        if coverage_error is not None:
                            self._record_step_error(coverage_error, "research")
                            step_failed = True
                            break
                        artifact = None
                        if raw_artifact is not None:
                            try:
                                artifact = ArtifactDraft.model_validate(raw_artifact)
                            except Exception as exc:
                                self._record_step_error(
                                    f"Invalid submit_answer artifact: {exc}",
                                    "formatting",
                                )
                                step_failed = True
                                break

                        self.ctx.note_answer_citations(
                            submit.args.get("cited_references"),
                            coverage,
                            submit.args.get("question_type"),
                        )
                        self._answer_was_plain = self._plain_reply
                        self._answer_cited_nothing = not self._plain_reply and not (
                            self.ctx.cited_references or self.ctx.brain_items_used
                        )
                        held = held_tokens is not None
                        if (self._plain_reply and held) or (
                            self._answer_cited_nothing and self._lesson_turn_back_open(phase)
                        ):
                            # It names its sources before it is judged, as an
                            # accepted one would anyway.
                            await self._recover_citations(content)
                            self._recovered_for = content
                        turn_back = self._lesson_turn_back(phase, held=held)
                        if turn_back is not None:
                            logger.info(
                                "AgentExecutor: {} cited no primary source "
                                "for a shown lesson; turning it back.",
                                "held plain reply" if self._plain_reply else "answer",
                            )
                            last_result = [{"tool": "submit_answer", "error": turn_back}]
                            # Still the answer if the run ends before another.
                            synthesis_draft = (content, artifact)
                            break
                        if held_tokens:
                            for token in held_tokens:
                                yield token
                            held_tokens.clear()
                        if phase is not _AgentPhase.SYNTHESIZE and (
                            self.ctx.new_evidence_gathered
                            or self.ctx.has_completed_deep_research_gap_review()
                        ):
                            logger.info(
                                "AgentExecutor: evidence is ready; scheduling synthesis."
                            )
                            synthesis_draft = (content, artifact)
                            needs_final_synthesis = True
                            break

                        yield await self._final_response(content, artifact)
                        return

                    clarification = next(
                        (
                            call
                            for call in pending_tool_calls
                            if call.name == "request_clarification"
                        ),
                        None,
                    )
                    if clarification:
                        question = clarification.args.get(
                            "question", "Could you clarify?"
                        )
                        rejection = self._empty_clarification(question)
                        if rejection is not None:
                            logger.info(
                                "AgentExecutor: clarification asks no question; "
                                "turning it back."
                            )
                            last_result = [
                                {"tool": "request_clarification", "error": rejection}
                            ]
                            break
                        self.ctx.finish_without_response()
                        clarification_data = {
                            "question": question,
                            "usage": self.ctx.usage,
                        }
                        if self.ctx.source_candidates:
                            clarification_data["sources_consulted"] = [
                                candidate.model_dump(mode="json")
                                for candidate in self.ctx.source_candidates
                            ]
                        yield {
                            "event": "clarification",
                            "data": clarification_data,
                        }
                        return

                    if self.ctx.request_project_briefing_transition():
                        logger.info(
                            "AgentExecutor: loading Project briefing after a "
                            "fast-path tool transition."
                        )

                    self._visibility_intent = describe_calls(pending_tool_calls)
                    async for tool_event in self._execute_tools(
                        pending_tool_calls,
                        current_results,
                    ):
                        yield tool_event

                    last_result = current_results
                    self._refresh_evidence_token_count()

                    if self.ctx.needs_deep_research_gap_review():
                        needs_deep_research_gap_review = True

                    all_empty = (
                        all(
                            "error" in result
                            or not result.get("result", {}).get("data")
                            for result in current_results
                        )
                        if current_results
                        else True
                    )

                    if any(
                        _result_has_notebook_rejection(result)
                        for result in current_results
                    ):
                        logger.info(
                            "AgentExecutor: replanning after notebook admission "
                            "rejected evidence."
                        )
                        needs_replan = True
                        self.ctx.clear_empty_results()
                    elif all_empty:
                        if self.ctx.record_empty_result(
                            [(call.name, call.args) for call in pending_tool_calls]
                        ):
                            self.ctx.clear_empty_results()
                            self.ctx.empty_replans += 1
                            if (
                                self.ctx.empty_replans
                                >= self.ctx.limits.empty_replans_before_answer
                            ):
                                # Replanning keeps finding nothing: answer with
                                # what the run has instead of searching again.
                                logger.info("AgentExecutor: retrieval keeps finding nothing; answering.")
                                needs_final_synthesis = True
                            else:
                                logger.info(
                                    f"AgentExecutor: "
                                    f"{self.ctx.consecutive_empty_results} "
                                    "consecutive empty results. Forcing replan."
                                )
                                needs_replan = True
                    else:
                        self.ctx.clear_empty_results()
                        self.ctx.empty_replans = 0

                    break

            if not step_failed and not step_completed:
                self._record_step_error(
                    "LLM stream ended without a terminal step event",
                    "provider",
                )
                step_failed = True

            if step_failed and is_final_synthesis and synthesis_draft is not None:
                # Measured runs called tools that do not exist while synthesizing
                # and then failed the whole run; the draft was a valid answer.
                logger.info("AgentExecutor: synthesis failed; keeping the submitted answer.")
                yield await self._final_response(*synthesis_draft)
                return

            if step_failed:
                if (
                    self.ctx.consecutive_errors
                    >= self.ctx.limits.max_consecutive_errors
                ):
                    yield self._terminal_error()
                    return
                needs_replan = True
                continue

        if synthesis_draft is not None:
            yield await self._final_response(*synthesis_draft)
            return
        # Fallback if max attempts reached
        if self.ctx.consecutive_errors:
            yield self._terminal_error()
            return
        yield await self._fallback()

    async def _final_response(
        self, content: str, artifact: ArtifactDraft | None
    ) -> InternalAgentStreamEvent:
        if (
            self._answer_was_plain or self._answer_cited_nothing
        ) and self._recovered_for != content:
            await self._recover_citations(content)
        self._log_lesson_check()
        artifact = self._complete_artifact(content, artifact)
        response = self._wrap_final_response(
            content=content,
            usage=dict(self.ctx.usage),
            sources_consulted=self.ctx.sources_with_citations(),
            artifact=artifact.model_dump(mode="json") if artifact is not None else None,
        )
        await self._finalize_successfully(content)
        await self._record_brain_outcome()
        await self._record_salience()
        return response

    def _log_lesson_check(self) -> None:
        """Log whether an answer shown a domain lesson cited a primary source.

        Only a measurement: a domain lesson says a kind of claim was wrong
        before, and the fix is to read what was said, not Knoggin's summary
        of it. The tally per model shows whether code should require it.
        """

        lessons = list(getattr(self.ctx, "brain_lesson_handles", None) or [])
        if not lessons:
            return
        primary = sum(
            1 for reference in self.ctx.cited_references
            if RunNotebook.is_primary_reference(reference)
        )
        followed = {
            handle for handle, item_id in self.ctx.brain_handles.items()
            if item_id in set(self.ctx.brain_items_used)
        }
        logger.info(
            "Brain lesson check: model={} lessons={} cited_lessons={} "
            "primary_sources={} met={} plain={} turned_back={} fallback={} "
            "recovered={}",
            self.ctx.model or self.llm.agent_model,
            ",".join(lessons),
            ",".join(handle for handle in lessons if handle in followed) or "none",
            primary,
            "yes" if primary else "no",
            "yes" if self._answer_was_plain else "no",
            "yes" if self._lesson_turned_back else "no",
            "yes" if self._answer_was_fallback else "no",
            "yes" if (
                self._answer_was_plain or self._answer_cited_nothing
                or self._answer_was_fallback
            ) else "no",
        )

    def _empty_clarification(self, question: object) -> str | None:
        """Why a clarification that asks the user nothing is not sent, or None.

        Measured runs called request_clarification to say what they would do
        next ("Let me check the original message") or with placeholder text;
        either ended the run with no answer. Refused once, while a step is
        left: a second one is sent as it is.
        """

        text = question.strip() if isinstance(question, str) else ""
        if (
            self._clarification_refused
            or "?" in text
            or "\uff1f" in text
            or self.ctx.attempt_count >= self.ctx.limits.max_attempts
        ):
            return None
        self._clarification_refused = True
        return (
            "Not sent: request_clarification asks the user a question, and this "
            "asks none. To keep researching, call a retrieval tool; to answer, "
            "use submit_answer."
        )

    def _lesson_turn_back_open(self, phase: _AgentPhase) -> bool:
        """Whether this step's answer could still be turned back for a lesson.

        Only for the models configured to enforce domain lessons, once per
        run, while the run can still read a source: never during synthesis
        or on the last step.
        """

        lessons = list(getattr(self.ctx, "brain_lesson_handles", None) or [])
        model = self.ctx.model or self.llm.agent_model
        return bool(
            lessons
            and not self._lesson_turned_back
            and phase is not _AgentPhase.SYNTHESIZE
            and self.ctx.limits.enforces_lessons(model)
            and self.ctx.attempt_count < self.ctx.limits.max_attempts
            and self.ctx.call_count < self.ctx.limits.max_calls
        )

    def _lesson_turn_back(self, phase: _AgentPhase, *, held: bool = False) -> str | None:
        """Why the submitted answer must read its source first, or None.

        A domain lesson in working memory says a kind of claim was wrong
        before and asks for the primary source. While the turn-back is open
        (``_lesson_turn_back_open``), an answer that cites none is turned
        back once. A plain reply only when its text was ``held``: otherwise
        it has already streamed to the user.
        """

        lessons = list(self.ctx.brain_lesson_handles or [])
        if (
            not self._lesson_turn_back_open(phase)
            or (self._plain_reply and not held)
            or any(
                RunNotebook.is_primary_reference(reference)
                for reference in self.ctx.cited_references
            )
        ):
            return None
        self._lesson_turned_back = True
        named = "; ".join(
            f"[{handle}] {self.ctx.brain_lessons.get(handle, '')}".rstrip()
            for handle in lessons
        )
        enabled = _enabled_tools(self.ctx)
        # Measured: naming Episodes and the Context as summaries, and saying
        # how to read the messages, left Gemma 4 more often on the wrong date.
        tools = [
            name for name in (
                "search_knowledge_messages",
                "read_episode_messages",
                "search_project_documents",
            )
            if enabled is None or name in enabled
        ]
        how = f" ({', '.join(tools)})" if tools else ""
        return (
            f"Answer not accepted yet. Working memory {named} applies, and the "
            "answer cites no message, document or page. Read the source"
            f"{how}, then submit again, citing what you read."
        )

    async def _recover_citations(self, content: str) -> None:
        """Name what an uncited answer relied on; its text stays as it is.

        Without this, a plain reply (one that skipped submit_answer), an
        answer whose citations named nothing the run holds, or the fallback
        summary cites nothing: no sources, no tool or Brain credit. A failed
        call leaves it that way.
        """

        kind = (
            "fallback summary" if self._answer_was_fallback
            else "plain reply" if self._answer_was_plain
            else "uncited answer"
        )

        evidence = build_evidence_context(self.ctx) if self.ctx.has_any() else ""
        memory = self.ctx.working_memory if self.ctx.brain_handles else ""
        if not evidence and not memory:
            return
        try:
            found = await recover_citations(
                self.llm, query=self.ctx.user_query, answer=content,
                evidence=evidence, working_memory=memory,
                model=self.llm.agent_model, aac_budget=self._aac_budget,
            )
        except Exception as exc:  # noqa: BLE001 - the answer goes out regardless
            logger.info(
                "AgentExecutor: {}; no citations recovered ({}).",
                kind, type(exc).__name__,
            )
            return
        self.ctx.note_answer_citations(found.cited_references, None, found.question_type)
        logger.info(
            "AgentExecutor: {}; recovered {} citations and {} Brain lines ({}).",
            kind, len(self.ctx.cited_references), len(self.ctx.brain_items_used),
            ", ".join(found.cited_references) or "none",
        )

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

    async def _step(
        self,
        date: str,
        model: Optional[str],
        reasoning: str,
        phase: _AgentPhase,
        documents_context: str,
        document_focus_context: str,
        last_result: Optional[List[Dict]],
        project_brief: str = "",
        project_context: str = "",
        gap_review: bool = False,
    ) -> AsyncGenerator[InternalAgentStreamEvent, None]:
        """A single LLM reasoning step."""
        tool_schemas = self._tool_schemas_for_phase(phase)
        runtime_instructions = (
            get_runtime_instructions(tool_schemas)
            if phase is _AgentPhase.SYNTHESIZE
            else tiered_runtime_instructions(self._callable_tool_schemas(phase), tool_schemas)
            if self._tiered(phase)
            else self.ctx.tool_runtime.runtime_instructions
        )
        try:
            system_prompt, user_message = self._bounded_prompt(
                date=date, phase=phase, gap_review=gap_review,
                documents_context=documents_context,
                document_focus_context=document_focus_context,
                project_brief=project_brief, project_context=project_context,
                runtime_instructions=runtime_instructions,
                tool_schemas=tool_schemas, last_result=last_result,
            )
        except PromptBudgetExceeded:
            yield {
                "event": "step_error",
                "data": {
                    "kind": "formatting",
                    "message": "The fixed prompt exceeds the configured input budget.",
                    "code": "prompt_budget_exceeded",
                    "retryable": False,
                },
            }
            return
        self.ctx.clear_last_error()
        self._capture_prompt(system_prompt, user_message, tool_schemas)
        saw_tool_calls = False
        self._plain_reply = False

        llm_events = self.llm.stream_with_tools(
            system=system_prompt,
            user=user_message,
            tools=tool_schemas,
            model=model or self.llm.agent_model,
            temperature=self.ctx.temperature,
            reasoning=reasoning,
            aac_budget=self._aac_budget,
            max_completion_tokens=self.ctx.memory_budget.response_reserve_tokens,
        )
        try:
            async for event in llm_events:
                if event["event"] == "tool_calls":
                    saw_tool_calls = True
                    yield event
                elif event["event"] == "step_completed" and not saw_tool_calls:
                    text = (event["data"].get("content") or "").strip()
                    truncated = event["data"].get("finish_reason") == "length"
                    # A reply cut off at the output cap is not a final answer.
                    answer = strip_reply_scaffolding(text) if text else ""
                    if not truncated and text and not answer:
                        # Only a written-out plan or tool call: not an answer.
                        yield {
                            "event": "step_error",
                            "data": {
                                "kind": "formatting",
                                "message": (
                                    "Your reply wrote a plan or a tool call as text. "
                                    "Call tools through the tool interface, or answer "
                                    "with submit_answer."
                                ),
                                "usage": event["data"]["usage"],
                            },
                        }
                    elif not truncated and text and any(
                        schema["function"]["name"] == "submit_answer"
                        for schema in tool_schemas
                    ):
                        # A plain reply with no tool call is the final answer,
                        # without any plan or tool calls it wrote out.
                        if answer != text:
                            logger.info(
                                "AgentExecutor: plain reply carried {} characters "
                                "of written-out plan or tool calls; removed.",
                                len(text) - len(answer),
                            )
                        text = answer
                        self._plain_reply = True
                        yield {
                            "event": "tool_calls",
                            "data": {
                                "content": "",
                                "calls": [
                                    {
                                        "id": str(uuid.uuid4()),
                                        "name": "submit_answer",
                                        "arguments": json.dumps({"content": text}),
                                    }
                                ],
                            },
                        }
                        yield event
                    elif truncated:
                        # The model spent the whole reply cap, usually on thinking.
                        yield {
                            "event": "step_error",
                            "data": {
                                "kind": "truncated",
                                "message": (
                                    "Your reply hit the output limit before it called a "
                                    "tool or gave an answer. Think briefly, then call "
                                    "a tool or answer."
                                ),
                                "usage": event["data"]["usage"],
                            },
                        }
                    else:
                        yield {
                            "event": "step_error",
                            "data": {
                                "kind": "formatting",
                                "message": (
                                    "You must either call an investigative tool or "
                                    "reply with your answer."
                                ),
                                "usage": event["data"]["usage"],
                            },
                        }
                else:
                    yield event
        except LLMBudgetExceededError:
            logger.info("LLM budget exhausted before a provider request")
            yield {
                "event": "step_error",
                "data": {
                    "kind": "provider",
                    "message": "LLM budget exhausted",
                    "code": "llm_budget_exhausted",
                    "retryable": False,
                },
            }
        except ConfigurationError as e:
            logger.error(f"LLM API Stream is not configured: {e}")
            yield {
                "event": "step_error",
                "data": {
                    "kind": "provider",
                    "message": "LLM model is not configured",
                    "code": "model_not_configured",
                    "retryable": False,
                },
            }
        except LLMError as e:
            logger.error(f"LLM API Stream failed: {e}")
            yield {
                "event": "step_error",
                "data": {
                    "kind": "provider",
                    "message": "LLM provider unavailable",
                },
            }
        finally:
            # A stopped run closes this step mid-stream; close the provider
            # stream with it instead of leaving it to the generator finalizer.
            close = getattr(llm_events, "aclose", None)
            if close is not None:
                await close()

    def _bounded_prompt(
        self, *, date, phase, gap_review, documents_context,
        document_focus_context, project_brief, project_context,
        runtime_instructions, tool_schemas, last_result,
    ) -> tuple[tuple[str, str], str]:
        """Fit every memory category around the actual fixed prompt for this step."""
        budget = self.ctx.memory_budget
        counter = getattr(self.llm, "count_tokens", None)
        counter = counter if callable(counter) else None
        parts = {
            "project_context": project_context,
            "run_notebook": (
                build_evidence_context(self.ctx, getattr(self, "_visibility_levels", None))
                if self.ctx.has_any() else ""
            ),
            "selected_notebook": (
                self.ctx.selected_notebook["context"] if self.ctx.selected_notebook else ""
            ),
            "conversation": format_conversation_history(self.ctx),
        }

        def system(context: str) -> tuple[str, str, str]:
            return get_agent_prompt_parts(
                user_name=self.ctx.user_name, current_time=date,
                persona=self.ctx.agent.persona, agent_name=self.ctx.agent.name,
                documents_context=documents_context,
                document_focus_context=document_focus_context,
                agent_brain=self.ctx.brain, project_brief=project_brief,
                open_loops=self._open_loops_text(),
                project_focus=self.ctx.project_focus,
                working_memory=self.ctx.working_memory,
                project_context=context, runtime_instructions=runtime_instructions,
                is_community=self.ctx.is_community,
                participants=self.ctx.current_participants, phase=phase,
                research_profile=self.ctx.research_profile, gap_review=gap_review,
            )

        def user(memory: dict[str, str]) -> str:
            return build_user_message(
                self.ctx, last_result,
                history_text=memory["conversation"],
                selected_notebook_text=memory["selected_notebook"],
                evidence_text=memory["run_notebook"],
            )

        empty = {key: "" for key in parts}
        tool_tokens = token_count(
            json.dumps(tool_schemas, sort_keys=True, default=str, separators=(",", ":")),
            counter,
        )
        # Covers provider message framing and small tool-envelope differences.
        framing_reserve = 64
        fixed_tokens = (
            token_count("".join(system("")), counter)
            + token_count(user(empty), counter)
            + tool_tokens + framing_reserve
        )
        memory = allocate_memory(parts, budget, budget.input_tokens - fixed_tokens, counter)
        for _ in range(16):
            system_prompt = system(memory["project_context"])
            user_message = user(memory)
            used = (
                token_count("".join(system_prompt), counter)
                + token_count(user_message, counter)
                + tool_tokens + framing_reserve
            )
            if used <= budget.input_tokens:
                stable, project, per_step = system_prompt
                # Providers such as Gemini cache the system message as one unit,
                # so per-step text (time, phase) leads the user message instead.
                return (stable, project), f"{per_step.strip()}\n\n{user_message}"
            overage = used - budget.input_tokens
            for key in reversed(budget.spare_priority):
                current = memory[key]
                if current:
                    allowance = max(0, token_count(current, counter) - overage - 1)
                    memory[key] = trim_to_tokens(
                        current, allowance, counter, tail=key == "conversation"
                    )
                    break
            else:
                break
        raise PromptBudgetExceeded("Prompt exceeds configured input budget")

    async def _ensure_project_briefing(self) -> tuple[str, str, str]:
        """Return run-cached persistent Project prompt material."""

        briefing = self.ctx.project_briefing
        if not briefing.needs_load:
            return briefing.brief, briefing.context, briefing.documents_context

        # return_exceptions so no sibling loader keeps running after one fails.
        outcomes = await asyncio.gather(
            self._load_project_brief(),
            self._load_project_context(),
            self._load_documents_context(),
            return_exceptions=True,
        )
        for outcome in outcomes:
            if isinstance(outcome, BaseException) and not isinstance(outcome, Exception):
                raise outcome
        failed = [item for item in outcomes if isinstance(item, Exception)]
        brief, context, documents_context = (
            "" if isinstance(item, Exception) else item for item in outcomes
        )
        if failed:
            # Left empty for this step only; the next step tries the load again.
            logger.warning(
                "AgentExecutor: Project briefing partly unavailable ({})",
                ", ".join(type(item).__name__ for item in failed),
            )
            return brief, context, documents_context
        self.ctx.record_project_briefing_loaded(
            brief=brief,
            context=context,
            documents_context=documents_context,
            content_token_count=self._count_project_briefing_tokens(
                brief,
                context,
                documents_context,
            ),
        )
        logger.info(
            "AgentExecutor: loaded Project briefing ({}, {} content tokens).",
            briefing.requested_reason,
            self.ctx.project_briefing.content_token_count,
        )
        return brief, context, documents_context

    def _count_project_briefing_tokens(self, *parts: str) -> int:
        """Measure the optional Project payload without requiring provider usage data."""

        counter = getattr(self.llm, "count_tokens", None)
        if not callable(counter):
            return 0
        try:
            count = counter("\n".join(part for part in parts if part))
        except Exception:
            return 0
        return count if isinstance(count, int) and count >= 0 else 0

    async def _load_project_brief(self) -> str:
        """Load the user-owned PROJECT.md brief without making a run block."""
        document_service = getattr(self.tools, "document_service", None)
        reader = getattr(document_service, "read_project_brief", None)
        if reader is None:
            return ""
        try:
            content = await reader()
        except FileNotFoundError:
            return ""
        if not isinstance(content, str):
            return ""
        return content

    async def _load_documents_context(self) -> str:
        """Load the indexed-document manifest only with persistent Project context."""

        if not getattr(self.tools, "document_service", None):
            return ""
        loader = getattr(self.tools, "get_document_manifest", None)
        if not callable(loader):
            return ""
        manifest = await loader()
        if not isinstance(manifest, list) or not manifest:
            return ""
        return format_documents_context(manifest)

    async def _load_project_context(self) -> str:
        """Render bounded current Context from canonical storage only."""

        knowledge_store = getattr(self.tools, "knowledge_store", None)
        domain = getattr(self.tools, "compiled_domain", None)
        if knowledge_store is None or domain is None:
            return ""
        try:
            revision = await knowledge_store.get_current_project_context_revision(
                user_name=self.ctx.user_name,
                project_id=self.ctx.project_id,
            )
            if revision is None:
                return ""
            snapshot = await knowledge_store.get_project_context_snapshot(
                revision.revision_id,
                user_name=self.ctx.user_name,
                project_id=self.ctx.project_id,
            )
            if snapshot is None or not snapshot.blocks:
                return ""
            supports_by_block = await knowledge_store.get_project_context_block_supports(
                [block.block_id for block in snapshot.blocks],
                user_name=self.ctx.user_name,
                project_id=self.ctx.project_id,
            )
            rendered = render_context_model_input(
                snapshot,
                domain,
                supports_by_block=supports_by_block,
            )
        except Exception as exc:
            logger.warning(
                "AgentExecutor: canonical Project Context unavailable ({})",
                type(exc).__name__,
            )
            raise
        return rendered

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

    def _record_step_error(self, message: str, kind: str) -> None:
        self.ctx.record_error(message)
        logger.warning(
            f"AgentExecutor: {kind} step failure "
            f"({self.ctx.consecutive_errors}/"
            f"{self.ctx.limits.max_consecutive_errors}): {message}"
        )

    def _terminal_error(
        self,
        *,
        code: str | None = None,
        retryable: bool | None = None,
    ) -> ErrorEvent:
        self.ctx.finish_without_response()
        data: dict = {"message": PUBLIC_AGENT_FAILURE_MESSAGE}
        if code is not None:
            data["code"] = code
        if retryable is not None:
            data["retryable"] = retryable
        return {
            "event": "error",
            "data": data,
        }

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

    def _accumulate_usage(self, usage: Optional[StreamUsage]):
        self.ctx.record_usage(usage)

    def _wrap_final_response(
        self,
        *,
        content: str,
        usage: StreamUsage,
        sources_consulted: List[SourceReferenceCandidate],
        artifact: Optional[Dict] = None,
    ) -> ResponseEvent:
        event: ResponseEvent = {
            "event": "response",
            "data": {
                "content": content,
                "usage": usage,
                "research_mode": self.ctx.research_profile.mode,
            },
        }
        if sources_consulted:
            event["data"]["sources_consulted"] = [
                candidate.model_dump(mode="json") for candidate in sources_consulted
            ]
        if artifact is not None:
            event["data"]["artifact"] = artifact
        return event

    def _complete_artifact(
        self,
        content: str,
        artifact: ArtifactDraft | None,
    ) -> ArtifactDraft | None:
        """Apply the selected mode's final artifact policy."""

        profile = self.ctx.research_profile
        expected_kind = profile.default_artifact_kind
        if artifact is None and expected_kind is not None:
            artifact = default_artifact_from_answer(content, kind=expected_kind)
        elif artifact is not None and expected_kind is not None:
            if artifact.kind != expected_kind:
                artifact = artifact.model_copy(update={"kind": expected_kind})
        if artifact is not None and self.ctx.findings and len(artifact.blocks) < 50:
            artifact = artifact.model_copy(update={
                "blocks": (*artifact.blocks, findings_table(self.ctx.findings)),
            })
        return artifact

    async def _finalize_successfully(self, content: str) -> None:
        """Seal a successful run before the session commits its response."""

        self.ctx.finalize(content)
        if self._on_successful_completion is None:
            return
        try:
            await self._on_successful_completion(self.ctx.agent.config.id)
        except Exception:
            # The completed response remains valid even if a secondary
            # last-turn statistic cannot be persisted right now.
            logger.exception(
                "AgentExecutor: failed to record successful turn for {}",
                self.ctx.agent.config.id,
            )

    async def _load_open_loops(self) -> None:
        """Fire this project's open loops for this run. Never fails the run.

        Every run checks them, even a quick conversational turn that skips the
        Project briefing: a follow-up owed in the next chat must come back on
        its first turn.
        """

        postgres = getattr(self.tools, "postgres", None)
        if postgres is None or self.ctx.is_community:
            return
        try:
            fired = await OpenLoopStore(
                postgres, user_name=self.ctx.user_name, project_id=self.ctx.project_id
            ).fire(query=self.ctx.user_query, session_id=self.ctx.session_id)
        except Exception:
            logger.exception("AgentExecutor: could not load open loops")
            return
        self.ctx.open_loops = fired
        for index, loop in enumerate(fired, start=1):
            self.ctx.open_loop_handles[f"L{index}"] = str(loop["loop_id"])

    def _salience_store(self) -> SalienceStore | None:
        postgres = getattr(self.tools, "postgres", None)
        # Community discussion is not the user's own focus.
        if postgres is None or self.ctx.is_community:
            return None
        return SalienceStore(
            postgres, user_name=self.ctx.user_name, project_id=self.ctx.project_id
        )

    async def _load_project_focus(self) -> None:
        """Name what this project has been about lately. Never fails the run."""

        store = self._salience_store()
        if store is None:
            return
        try:
            self.ctx.project_focus = focus_text(await store.focus())
        except Exception:
            logger.exception("AgentExecutor: could not load the project focus")

    async def _record_salience(self) -> None:
        """Count what this answer cited toward salience. Never fails the run."""

        store = self._salience_store()
        if store is None or not self.ctx.user_message_id or not self.ctx.cited_references:
            return
        try:
            message_ids, entity_ids = cited_targets(
                self.ctx.cited_references, self.ctx.notebook.research_record
            )
            await store.record_citations(
                agent_run_id=self.ctx.run_id,
                question_message_id=self.ctx.user_message_id,
                message_ids=message_ids, entity_ids=entity_ids,
            )
        except Exception:
            logger.exception("AgentExecutor: could not record citations for salience")

    async def _load_working_memory(self) -> None:
        """Pick what the agent's Brain has learned that bears on this question.

        Never fails the run: without it the agent answers as it did before.
        """

        postgres = getattr(self.tools, "postgres", None)
        agent_id = str(getattr(self.ctx.agent.config, "id", "") or "")
        if postgres is None or not agent_id or self.ctx.is_community:
            return
        try:
            store = BrainStore(postgres, user_name=self.ctx.user_name, agent_id=agent_id)
            await self._guess_question_type(store)
            items = await store.active_items()
            if not items:
                return
            projects = await store.project_labels(
                [project for item in items for project in item["learned_in"]]
            )
            memory = select_working_memory(
                items, query=self.ctx.user_query, project_id=self.ctx.project_id,
                projects=projects, question_type=self.ctx.question_type_guess,
            )
        except Exception:
            logger.exception("AgentExecutor: could not load working memory")
            return
        self.ctx.working_memory = memory.text()
        self.ctx.brain_items_shown = memory.shown_item_ids
        self.ctx.brain_handles = memory.handles
        self.ctx.brain_lesson_handles = memory.lesson_handles
        self.ctx.brain_lessons = memory.lessons

    async def _guess_question_type(self, store: BrainStore) -> None:
        """Embed the question once and guess its type from similar past ones.

        The vector is kept for the end of the run, when the agent's own label
        turns this question into an example for later guesses.
        """

        retrieval = getattr(self.tools, "knowledge_retrieval", None)
        embedder = getattr(retrieval, "embedding_service", None)
        if embedder is None:
            return
        try:
            embedding = await embedder.encode_query(self.ctx.user_query)
            fingerprint = embedder.configuration_fingerprint
        except Exception:
            logger.exception("AgentExecutor: could not embed the question")
            return
        self.ctx.question_embedding = list(embedding)
        self.ctx.embedding_fingerprint = fingerprint
        try:
            self.ctx.question_type_guess = await store.guess_question_type(
                embedding, fingerprint=fingerprint
            )
        except Exception:
            # Without a guess, working memory shows the best tools across kinds.
            logger.exception("AgentExecutor: could not guess the question type")

    def _open_loops_text(self) -> str:
        if not self.ctx.open_loops:
            return ""
        handles = {loop_id: handle for handle, loop_id in self.ctx.open_loop_handles.items()}
        now = get_now()
        lines = []
        for loop in self.ctx.open_loops:
            age = (now - loop["created_at"]).days if loop.get("created_at") else None
            when = "today" if age == 0 else f"{age} days ago" if age else "earlier"
            kind = loop["kind"].replace("_", "-")
            lines.append(
                f"- {handles[str(loop['loop_id'])]} ({kind}, {when}): {loop['statement']}"
            )
        return "\n".join(lines)

    async def _start_capture(
        self, current_time: str, user_timezone: Optional[str], document_focus_context: str,
    ) -> None:
        """Record what this run was given, for replay. Never fails the run."""

        if self._capture is None:
            return
        ctx = self.ctx
        await self._capture.start({
            "question": ctx.user_query,
            "history": ctx.history,
            "history_summary": ctx.history_summary,
            "current_time": current_time,
            "timezone": user_timezone,
            "agent": {
                "id": getattr(ctx.agent.config, "id", None),
                "name": ctx.agent.name,
                "persona": ctx.agent.persona,
            },
            "model": ctx.model or self.llm.agent_model,
            "temperature": ctx.temperature,
            "brain": ctx.brain,
            "working_memory": ctx.working_memory,
            "brain_items_shown": ctx.brain_items_shown,
            "brain_handles": ctx.brain_handles,
            "question_type_guess": ctx.question_type_guess,
            "project_focus": ctx.project_focus,
            "open_loops": self._open_loops_text(),
            "research_profile": ctx.research_profile,
            "limits": ctx.limits,
            "memory_budget": ctx.memory_budget,
            "enabled_tools": ctx.enabled_tools,
            "additional_tool_schemas": ctx.additional_tool_schemas,
            "runtime_instructions": ctx.tool_runtime.runtime_instructions,
            "document_focus_context": document_focus_context,
            "selected_notebook": ctx.selected_notebook,
            "participants": ctx.current_participants,
            "user_message_id": ctx.user_message_id,
            "notebook_visibility": ctx.notebook_visibility,
            "quick_answer": ctx.quick_answer,
            "settings_choice": ctx.settings_choice,
            "tiered_tools": ctx.tiered_tools,
            "tool_preload": ctx.tool_preload,
            "preloaded_tools": sorted(ctx.loaded_tools),
            "notebook": ctx.notebook.as_dict() if ctx.has_any() else None,
        })

    def _reasoning(self, level: str) -> str:
        """A step's reasoning effort; one level less when the user asked for
        a quick answer."""

        if getattr(self.ctx, "quick_answer", False):
            return {"high": "medium", "medium": "low"}.get(level, level)
        return level

    async def _score_visibility(self, phase: _AgentPhase) -> dict | None:
        """This step's notebook levels; on any failure every record shows as usual."""

        self._visibility_levels = None
        if self._visibility is None:
            return None
        try:
            step = await self._visibility.levels_for_step(
                self.ctx, phase=phase.value, intent=self._visibility_intent,
            )
        except Exception:
            logger.warning(
                "AgentExecutor: notebook visibility failed; showing records as usual.",
                exc_info=True,
            )
            return None
        self._visibility_levels = step.levels or None
        return step.report

    def _capture_step(
        self, phase: _AgentPhase, model: Optional[str], reasoning: str, *,
        gap_review: bool, synthesis: bool, briefing: tuple[str, str, str],
        visibility: dict | None = None,
    ) -> None:
        """Record how this step calls the model; the previous step's output first."""

        self._flush_step_output()
        if self._capture is None:
            return
        self._capture.briefing(*briefing)
        self._capture.record("step", {
            "attempt": self.ctx.attempt_count,
            "phase": phase.value,
            "model": model,
            "reasoning": reasoning,
            "gap_review": gap_review,
            "synthesis": synthesis,
            "steers": self._capture_steers,
            "visibility": visibility,
            "tools": [
                (schema.get("function") or schema).get("name")
                for schema in self._tool_schemas_for_phase(phase)
            ],
        })
        self._capture_steers = []
        self._step_output = {
            "text": "", "content": "", "calls": [], "usage": None, "error": None,
            "prompt_tokens": None,
        }

    def _capture_prompt(
        self, system_prompt: tuple[str, str], user_message: str, tool_schemas=(),
    ) -> None:
        if self._step_output is None:
            return
        counter = getattr(self.llm, "count_tokens", None)
        if not callable(counter):
            return
        stable, project = system_prompt
        self._step_output["prompt_tokens"] = {
            "system_stable": counter(stable),
            "system_project": counter(project),
            "user": counter(user_message),
            # Formatted as replay counts them, so the two compare.
            "tool_schemas": counter(json.dumps(
                list(tool_schemas), sort_keys=True, default=str, separators=(",", ":"),
            )),
        }

    def _capture_step_event(self, event_type: str, data: dict) -> None:
        output = self._step_output
        if output is None:
            return
        if event_type == "token":
            output["text"] += data.get("content") or ""
        elif event_type == "tool_calls":
            output["calls"].extend(data.get("calls") or [])
            output["content"] += data.get("content") or ""
        elif event_type in ("step_completed", "step_error"):
            # The model call is over: record it before its tools run.
            output["usage" if event_type == "step_completed" else "error"] = (
                data.get("usage") if event_type == "step_completed" else data
            )
            self._flush_step_output()

    def _flush_step_output(self) -> None:
        if self._step_output is not None and self._capture is not None:
            self._capture.record("step_output", self._step_output)
        self._step_output = None

    def _capture_tool(
        self, call: _ToolCall, *, result: Any = None, admitted: bool | None = None,
        error: BaseException | None = None, skipped: str | None = None,
    ) -> None:
        """Record one tool call with its exact result, as the notebook got it."""

        if self._capture is None:
            return
        payload: dict[str, Any] = {
            "call_id": call.call_id, "tool": call.name, "args": call.args,
        }
        if skipped is not None:
            self._capture.record("tool_skipped", {**payload, "reason": skipped})
            return
        if error is not None:
            payload["error"] = f"{type(error).__name__}: {error}"
            # The result was recorded, then handling it failed.
            payload["after_result"] = call.call_id in self._captured_calls
        else:
            payload["result"] = result
            payload["admitted"] = admitted
        self._captured_calls.add(call.call_id)
        self._capture.record("tool_result", payload)

    async def _finish_capture(self, terminal: dict | None) -> None:
        if getattr(self, "_capture", None) is None:
            return
        self._flush_step_output()
        ctx = self.ctx
        status = {
            "response": "answered", "clarification": "clarification", "error": "failed",
        }.get(terminal["event"]) if terminal is not None else "stopped"
        try:
            await self._capture.finish(status or "failed", {
                "terminal": terminal["data"] if terminal is not None else None,
                "final_content": ctx.final_content,
                "usage": ctx.usage,
                "attempts": ctx.attempt_count,
                "synthesis_attempts": ctx.synthesis_attempt_count,
                "calls": ctx.call_count,
                "cited_references": ctx.cited_references,
                "question_type": ctx.question_type,
                "brain_items_used": ctx.brain_items_used,
                "visibility": (
                    self._visibility.summary(ctx)
                    if getattr(self, "_visibility", None) is not None else None
                ),
            })
        except Exception:
            logger.exception("AgentExecutor: could not record the run capture")

    async def _record_brain_outcome(self) -> None:
        """Teach the agent's Brain from this answered run. Never fails the run."""

        postgres = getattr(self.tools, "postgres", None)
        agent_id = str(getattr(self.ctx.agent.config, "id", "") or "")
        # Community discussion has no personal message to support a Brain write.
        if postgres is None or not agent_id or self.ctx.is_community:
            return
        try:
            outcome = derive_outcome(self.ctx)
            if outcome.shown_item_ids:
                followed = set(outcome.used_item_ids)
                labels = [
                    handle for handle, item_id in (getattr(self.ctx, "brain_handles", None) or {}).items()
                    if item_id in followed
                ]
                logger.info(
                    "Brain: the answer followed {} of {} working-memory lines{}",
                    len(followed), len(outcome.shown_item_ids),
                    f" ({', '.join(labels)})" if labels else "",
                )
            await BrainStore(
                postgres, user_name=self.ctx.user_name, agent_id=agent_id
            ).record(
                outcome,
                project_id=self.ctx.project_id,
                support_message_id=self.ctx.user_message_id,
            )
        except Exception:
            logger.exception("AgentExecutor: could not record the run in the Brain")

    async def _fallback(self) -> Dict:
        """Unified fallback when agent exhausts attempts."""
        logger.warning(
            "AgentExecutor: Entering fallback after "
            f"{self.ctx.attempt_count} attempts, "
            f"{self.ctx.call_count} tool calls. "
            f"Evidence: {self.ctx.has_any()}"
        )
        if (
            self.ctx.research_profile.mode != "normal"
            and not self.ctx.has_grounded_investigation_evidence()
        ):
            self.ctx.finish_without_response()
            clarification_data = {
                "question": (
                    "I couldn't complete the research because I didn't gather "
                    "usable evidence. Which source or detail should I investigate?"
                ),
                "usage": self.ctx.usage,
                "fallback": True,
            }
            if self.ctx.source_candidates:
                clarification_data["sources_consulted"] = [
                    candidate.model_dump(mode="json")
                    for candidate in self.ctx.source_candidates
                ]
            return {
                "event": "clarification",
                "data": clarification_data,
            }
        if self.ctx.has_any():
            summary = await self._generate_fallback_summary()
            content = summary or "I found information but couldn't summarize it."
            # The summary cites nothing itself; name what it drew on, as for a
            # plain reply, so the Brain and salience learn from this run too.
            self._answer_was_fallback = True
            if summary:
                await self._recover_citations(content)
            self._log_lesson_check()
            artifact = self._complete_artifact(content, None)
            await self._finalize_successfully(content)
            await self._record_brain_outcome()
            await self._record_salience()
            event = {
                "event": "response",
                "data": {
                    "content": content,
                    "usage": dict(self.ctx.usage),
                    "fallback": True,
                    "research_mode": self.ctx.research_profile.mode,
                },
            }
            if artifact is not None:
                event["data"]["artifact"] = artifact.model_dump(mode="json")
            if self.ctx.source_candidates:
                event["data"]["sources_consulted"] = [
                    candidate.model_dump(mode="json")
                    for candidate in self.ctx.source_candidates
                ]
            return event
        else:
            self.ctx.finish_without_response()
            clarification_data = {
                "question": found_nothing_message(self.ctx.previous_calls),
                "usage": self.ctx.usage,
                "fallback": True,
            }
            if self.ctx.source_candidates:
                clarification_data["sources_consulted"] = [
                    candidate.model_dump(mode="json")
                    for candidate in self.ctx.source_candidates
                ]
            return {
                "event": "clarification",
                "data": clarification_data,
            }

    async def _generate_fallback_summary(self) -> Optional[str]:
        """Generate a final response summary from accumulated evidence."""
        evidence_ctx = build_evidence_context(self.ctx)
        counter = getattr(self.llm, "count_tokens", None)
        counter = counter if callable(counter) else None
        system = "You are a helpful assistant providing a summary of found information."
        def prompt(context: str) -> str:
            return get_fallback_summary_prompt(
                self.ctx.user_name, self.ctx.user_query, context
            )
        fixed = token_count(system, counter) + token_count(prompt(""), counter) + 64
        available = self.ctx.memory_budget.input_tokens - fixed
        if available < 0:
            return None
        evidence_ctx = trim_to_tokens(evidence_ctx, available, counter)
        while evidence_ctx and token_count(system, counter) + token_count(prompt(evidence_ctx), counter) + 64 > self.ctx.memory_budget.input_tokens:
            evidence_ctx = trim_to_tokens(evidence_ctx, max(0, token_count(evidence_ctx, counter) - 1), counter)
        if token_count(system, counter) + token_count(prompt(evidence_ctx), counter) + 64 > self.ctx.memory_budget.input_tokens:
            return None

        user = prompt(evidence_ctx)
        try:
            text = await self.llm.generate_text(
                system=system,
                user=user,
                temperature=0.3,
                aac_budget=self._aac_budget,
            )
        except LLMError as exc:
            # The caller has evidence, so it falls back to its fixed text.
            logger.warning(
                "AgentExecutor: fallback summary failed ({})", type(exc).__name__
            )
            return None
        # generate_text returns no provider usage, so count the call here.
        prompt_tokens = token_count(system, counter) + token_count(user, counter)
        completion_tokens = token_count(text or "", counter)
        self.ctx.record_usage(
            {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
                "approximate": True,
            }
        )
        return text

    def _refresh_evidence_token_count(self) -> None:
        """Measure the bounded notebook after its admission-owned rollover."""

        evidence_str = build_evidence_context(self.ctx)
        self.ctx.set_evidence_token_count(self.llm.count_tokens(evidence_str))

    async def _emit_llm_call(self, model: Optional[str], reasoning: str):
        briefing = self.ctx.project_briefing
        await emit(
            self.ctx.session_id,
            "agent",
            "llm_call",
            {
                "run_id": self.ctx.run_id,
                "model": model,
                "reasoning": reasoning,
                "turn": self.ctx.attempt_count,
                "evidence_state": {
                    **self.ctx.notebook.capacity_report(),
                },
                "project_briefing": {
                    "mode": briefing.mode,
                    "reason": briefing.requested_reason,
                    "loaded": briefing.loaded,
                    "load_count": briefing.load_count,
                    "transition_count": briefing.transition_count,
                    "content_token_count": briefing.content_token_count,
                },
            },
            verbose_only=True,
        )
