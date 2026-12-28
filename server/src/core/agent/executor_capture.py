"""Run capture of AgentExecutor: recording a run's prompts, steps and tool calls for replay, and the Brain outcome it led to."""
from __future__ import annotations

import json
from typing import Any, Optional

from loguru import logger

from core.agent.brain_outcomes import derive_outcome
from core.agent.brain_store import BrainStore
from core.agent.executor_tools import _AgentPhase, _ToolCall


class CaptureRecording:
    """Run capture of AgentExecutor: recording a run's prompts, steps and tool calls for replay, and the Brain outcome it led to."""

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
