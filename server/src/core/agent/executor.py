from __future__ import annotations

import json
import uuid
from collections.abc import Awaitable, Callable
from typing import Any, AsyncGenerator, Dict, List, Optional
from zoneinfo import ZoneInfo

from loguru import logger

from common.exceptions import (
    ConfigurationError,
    LLMBudgetExceededError,
    LLMError,
)
from common.schema.agent.stream import (
    AgentExecutionEvent,
    ErrorEvent,
    InternalAgentStreamEvent,
    ResponseEvent,
    StreamUsage,
)
from common.schema.artifacts import (
    ArtifactDraft,
    default_artifact_from_answer,
)
from common.schema.source.references import SourceReferenceCandidate
from common.utils.diagnostic_context import diagnostic_scope
from common.utils.events import emit
from common.utils.time_utils import get_now, user_zone, zone_name
from core.agent.answer_citations import recover_citations
from core.agent.executor_capture import CaptureRecording
from core.agent.executor_context import PromptContext
from core.agent.executor_tools import ToolExecution, _AgentPhase, _ToolCall
from core.agent.formatters import (
    format_document_focus_context,
)
from core.agent.notebook import RunNotebook
from core.agent.notebook_visibility import describe_calls
from core.agent.prompt_budget import (
    PromptBudgetExceeded,
    token_count,
    trim_to_tokens,
)
from core.agent.prompt_context import (
    _enabled_tools,
    build_evidence_context,
)
from core.agent.reply_scaffolding import strip_reply_scaffolding
from core.agent.run import AgentRun
from core.agent.run_capture import RunCapture
from core.agent.system_prompt import (
    get_fallback_summary_prompt,
)
from core.agent.tools.findings import findings_table
from core.agent.tools.registry import (
    Tools,
    get_runtime_instructions,
    install_tool_runtime,
    tiered_runtime_instructions,
)
from infrastructure.llm_client import LLMService

PUBLIC_AGENT_FAILURE_MESSAGE = (
    "The agent couldn't complete this request. Please try again."
)


def _result_has_notebook_rejection(result: Dict) -> bool:
    """Whether an executor result requires an immediate evidence replan."""

    model_result = result.get("result")
    if not isinstance(model_result, dict):
        return False
    admission = model_result.get("notebook_admission")
    return isinstance(admission, dict) and admission.get("accepted") is False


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


class AgentExecutor(PromptContext, CaptureRecording, ToolExecution):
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
