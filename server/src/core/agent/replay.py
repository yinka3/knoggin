"""Replay a captured agent run against the current code.

A capture (core.agent.run_capture) holds a run's inputs, each step's model
output and every tool call with its exact result. Replaying builds the run
again from the inputs and serves the recorded tool results instead of live
memory, so a prompt-side change (notebook rendering, budget split, rollover
rule, the tools a phase offers, the model per phase) can be measured on the
evidence the original run saw.

Model, two modes:

- ``recorded``: the model's recorded outputs are played back step by step.
  No model is called and nothing is spent; each step's prompt is built by the
  current code and measured. For rendering and budget changes.
- ``live``: the configured model answers each step, so the agent may choose
  differently. For planning and tool-choice changes.

Tools, two modes:

- ``strict``: only recorded results. The replay stops at the first call the
  original run did not make (or made with other arguments).
- ``lenient``: a call that was not recorded gets an error result telling the
  agent so, and the run goes on.

Nothing is written: the replay has no database, so the Brain, salience and
source records are left alone.
"""

from __future__ import annotations

import json
from contextlib import ExitStack
from dataclasses import dataclass, field, fields
from datetime import datetime
from types import SimpleNamespace
from typing import Any, Callable, Literal
from unittest.mock import patch
from zoneinfo import ZoneInfo

from common.exceptions import ToolExecutionError
from common.schema.agent.identity import AgentConfig
from common.schema.agent.research import ResearchProfile
from common.schema.agent.settings import PromptMemoryBudget
from core.agent.run import AgentIdentity, AgentRun, AgentRunLimits

ModelMode = Literal["recorded", "live"]
ToolMode = Literal["strict", "lenient"]

_ZERO_USAGE = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
               "approximate": True}


@dataclass
class RecordedStep:
    step: dict[str, Any]
    briefing: dict[str, Any] | None
    output: dict[str, Any] | None = None
    tools: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class RecordedRun:
    run_id: str
    user_name: str
    project_id: str
    session_id: str
    status: str
    inputs: dict[str, Any]
    outcome: dict[str, Any] | None
    truncated: bool
    events: list[tuple[str, dict[str, Any]]]

    @classmethod
    def from_rows(cls, row: dict[str, Any], event_rows: list[dict[str, Any]]) -> "RecordedRun":
        return cls(
            run_id=row["run_id"], user_name=row["user_name"],
            project_id=row["project_id"], session_id=row["session_id"],
            status=row["status"], inputs=row["inputs"], outcome=row.get("outcome"),
            truncated=bool(row.get("truncated")),
            events=[(event["kind"], event["payload"]) for event in event_rows],
        )

    def steps(self) -> list[RecordedStep]:
        """Each model step with the briefing it used, its output and its tools."""

        steps: list[RecordedStep] = []
        briefing = None
        for kind, payload in self.events:
            if kind == "briefing":
                briefing = payload
            elif kind == "step":
                steps.append(RecordedStep(step=payload, briefing=briefing))
            elif kind == "step_output" and steps:
                steps[-1].output = payload
            elif kind in ("tool_result", "tool_skipped") and steps:
                steps[-1].tools.append({"kind": kind, **payload})
        return steps


async def load_recorded_run(postgres: Any, run_id: str) -> RecordedRun:
    row = await postgres.fetch_one(
        "SELECT * FROM public.agent_run_captures WHERE run_id = %s", (run_id,),
    )
    if row is None:
        raise LookupError(f"No captured run {run_id!r}")
    if row["status"] == "running":
        raise ValueError(f"Run {run_id!r} has not finished; its events are not written yet")
    events = await postgres.fetch_all(
        "SELECT kind, payload FROM public.agent_run_capture_events "
        "WHERE run_id = %s ORDER BY sequence", (run_id,),
    )
    return RecordedRun.from_rows(row, events)


def _args_key(name: str, args: Any) -> str:
    return f"{name}\n{json.dumps(args, sort_keys=True, default=str)}"


class _RecordedTools:
    """Serve each recorded result once, in the order the run got them."""

    def __init__(self, recorded: RecordedRun, mode: ToolMode) -> None:
        self._mode = mode
        self._results: dict[str, list[dict[str, Any]]] = {}
        for step in recorded.steps():
            for tool in step.tools:
                if tool["kind"] == "tool_result" and not tool.get("after_result"):
                    self._results.setdefault(_args_key(tool["tool"], tool["args"]), []).append(tool)
        self.served = 0
        self.missing: list[dict[str, Any]] = []
        # Set in strict mode at the first call the recording cannot answer;
        # the replay stops there. (An exception would only reach the agent
        # as a failed tool call.)
        self.divergence: dict[str, Any] | None = None

    async def __call__(self, _tools: Any, name: str, args: dict[str, Any]) -> Any:
        queue = self._results.get(_args_key(name, args))
        recorded = queue.pop(0) if queue else None
        result = (recorded or {}).get("result")
        omitted = isinstance(result, dict) and set(result) == {"omitted_bytes"}
        if recorded is None or omitted:
            reason = (
                "recorded result was stored without its body (capture size limit)"
                if omitted else "tool call not in the recording"
            )
            self.missing.append({"tool": name, "args": args, "reason": reason})
            if self._mode == "strict" and self.divergence is None:
                self.divergence = {"reason": reason, "tool": name, "args": args}
            raise ToolExecutionError(
                name, f"Replay: no recorded result for {name} with these arguments."
            )
        if "error" in recorded:
            raise ToolExecutionError(name, str(recorded["error"]))
        self.served += 1
        return result


class ReplayLLM:
    """Plays back recorded model outputs, or asks a live model, and measures
    every prompt the current code builds."""

    def __init__(
        self, recorded: RecordedRun, *, mode: ModelMode,
        count_tokens: Callable[[str], int], live: Any = None,
    ) -> None:
        if mode == "live" and live is None:
            raise ValueError("A live replay needs a model service")
        self._steps = recorded.steps()
        self._mode = mode
        self._live = live
        self.count_tokens = count_tokens
        self.agent_model = (
            getattr(live, "agent_model", None) if mode == "live" else None
        ) or recorded.inputs.get("model")
        self.extraction_model = getattr(live, "extraction_model", self.agent_model)
        self.prompts: list[dict[str, Any]] = []
        self.outputs: list[dict[str, Any]] = []
        self.divergence: dict[str, Any] | None = None

    async def stream_with_tools(self, **kwargs: Any):
        system = kwargs.get("system", "")
        # Counted part by part, as the capture counted the original prompt.
        parts = [system] if isinstance(system, str) else list(system)
        tools = kwargs.get("tools") or []
        self.prompts.append({
            "system": sum(self.count_tokens(part) for part in parts),
            "user": self.count_tokens(kwargs.get("user") or ""),
            "tool_schemas": self.count_tokens(
                json.dumps(tools, sort_keys=True, default=str, separators=(",", ":"))
            ),
            "tool_count": len(tools),
            "model": kwargs.get("model"),
            "reasoning": kwargs.get("reasoning"),
        })
        output = {"text": "", "calls": [], "error": None, "usage": None}
        # Registered now and filled as events arrive: the executor stops
        # reading at step_completed without closing the stream, so nothing
        # after the last yield can be relied on to run before the report.
        self.outputs.append(output)
        if self._mode == "live":
            try:
                async for event in self._live.stream_with_tools(**kwargs):
                    _note_output(output, event)
                    yield event
            except Exception as exc:
                # The executor reports this only as "provider unavailable".
                output["error"] = {"exception": f"{type(exc).__name__}: {exc}"}
                raise
            return
        index = len(self.prompts) - 1
        recorded = self._steps[index].output if index < len(self._steps) else None
        if recorded is None:
            self.divergence = {
                "reason": "the replay took a step the original run did not",
                "step": index + 1,
            }
            event = {"event": "step_error", "data": {
                "kind": "provider", "message": self.divergence["reason"],
                "code": "model_not_configured", "retryable": False,
            }}
            _note_output(output, event)
            yield event
            return
        if recorded.get("text"):
            yield {"event": "token", "data": {"content": recorded["text"]}}
        if recorded.get("calls"):
            yield {"event": "tool_calls", "data": {
                "content": recorded.get("content") or "", "calls": recorded["calls"],
            }}
        if recorded.get("error"):
            event = {"event": "step_error", "data": recorded["error"]}
        else:
            event = {"event": "step_completed",
                     "data": {"usage": recorded.get("usage") or dict(_ZERO_USAGE)}}
        _note_output(output, event)
        output.update(text=recorded.get("text") or "", calls=recorded.get("calls") or [])
        yield event

    async def generate_text(self, **kwargs: Any) -> str:
        if self._mode == "live":
            return await self._live.generate_text(**kwargs)
        return ""

    async def generate_structured(self, **kwargs: Any) -> Any:
        if self._mode == "live":
            return await self._live.generate_structured(**kwargs)
        # Recovering a plain answer's citations needs a model; it is skipped.
        raise RuntimeError("Not replayed without a live model")


def _note_output(output: dict[str, Any], event: dict[str, Any]) -> None:
    kind, data = event.get("event"), event.get("data") or {}
    if kind == "token":
        output["text"] += data.get("content") or ""
    elif kind == "tool_calls":
        output["calls"].extend(data.get("calls") or [])
    elif kind == "step_completed":
        output["usage"] = data.get("usage")
    elif kind == "step_error":
        output["error"] = data


def _dataclass_from(cls: type, values: dict[str, Any]) -> Any:
    """Build a dataclass from recorded values, ignoring fields it no longer has."""

    known = {item.name for item in fields(cls)}
    kept = {key: value for key, value in values.items() if key in known}
    if "tool_limits" in kept:
        kept["tool_limits"] = tuple(tuple(pair) for pair in kept["tool_limits"])
    return cls(**kept)


def build_run(recorded: RecordedRun, *, tiered_tools: bool | None = None) -> AgentRun:
    """The run as it started, from its recorded inputs.

    ``tiered_tools`` replaces how the run disclosed its tools, to compare.
    """

    inputs = recorded.inputs
    agent = inputs.get("agent") or {}
    persona = agent.get("persona") or ""
    identity = AgentIdentity(
        config=AgentConfig(
            id=agent.get("id") or "replay",
            name=agent.get("name") or "Agent",
            # Placeholders: the prompt uses the recorded persona text below.
            persona={key: "recorded" for key in (
                "attention_bias", "reasoning_style", "social_temperament",
                "communication_signature", "productive_flaw",
            )},
        ),
        name=agent.get("name") or "Agent",
        persona=persona,
    )
    run = AgentRun.open(
        user_name=recorded.user_name,
        project_id=recorded.project_id,
        session_id=recorded.session_id,
        user_query=inputs["question"],
        run_id=f"replay-{recorded.run_id}",
        agent=identity,
        limits=_dataclass_from(AgentRunLimits, inputs.get("limits") or {}),
        model=inputs.get("model"),
        temperature=inputs.get("temperature", 0.7),
        brain=inputs.get("brain") or "",
        enabled_tools=inputs.get("enabled_tools"),
        additional_tool_schemas=inputs.get("additional_tool_schemas") or [],
        research_profile=(
            ResearchProfile.model_validate(inputs["research_profile"])
            if inputs.get("research_profile") else None
        ),
        history=inputs.get("history") or [],
        history_summary=inputs.get("history_summary") or "",
        selected_notebook=inputs.get("selected_notebook"),
        memory_budget=(
            PromptMemoryBudget.model_validate(inputs["memory_budget"])
            if inputs.get("memory_budget") else None
        ),
        current_participants=inputs.get("participants") or [],
        user_message_id=inputs.get("user_message_id"),
        notebook_visibility=bool(inputs.get("notebook_visibility")),
        tiered_tools=(
            bool(inputs.get("tiered_tools")) if tiered_tools is None else tiered_tools
        ),
    )
    run.working_memory = inputs.get("working_memory") or ""
    run.brain_items_shown = list(inputs.get("brain_items_shown") or [])
    run.brain_handles = dict(inputs.get("brain_handles") or {})
    run.question_type_guess = inputs.get("question_type_guess")
    run.project_focus = inputs.get("project_focus") or ""
    if run.tiered_tools:
        # The listed tools JEV loaded before the first step.
        run.loaded_tools.update(inputs.get("preloaded_tools") or ())
    return run


def _recorded_now(inputs: dict[str, Any]) -> datetime:
    zone = ZoneInfo(inputs.get("timezone") or "UTC")
    text = (inputs.get("current_time") or "")[:16]
    try:
        return datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=zone)
    except ValueError:
        return datetime.now(zone)


async def replay(
    recorded: RecordedRun,
    *,
    model: ModelMode = "recorded",
    tools: ToolMode = "strict",
    count_tokens: Callable[[str], int],
    live_llm: Any = None,
    agent_model: str | None = None,
    tiered_tools: bool | None = None,
) -> dict[str, Any]:
    """Run the captured run again with the current code and compare.

    ``agent_model`` replaces the model the run used, to compare models, and
    ``tiered_tools`` how its steps disclosed their tools.
    """

    from core.agent.executor import AgentExecutor
    from core.agent.notebook_visibility import RecordedVisibility

    steps = recorded.steps()
    inputs = recorded.inputs
    llm = ReplayLLM(recorded, mode=model, count_tokens=count_tokens, live=live_llm)
    served = _RecordedTools(recorded, tools)
    run = build_run(recorded, tiered_tools=tiered_tools)
    if agent_model:
        run.model = agent_model
    executor = AgentExecutor(
        run, llm, SimpleNamespace(document_service=None, postgres=None),
        take_steer=None,
        # The notebook levels each step of the original run rendered with.
        visibility=RecordedVisibility([step.step.get("visibility") for step in steps]),
    )
    briefings = [step.briefing or {} for step in steps] or [{}]
    steers = [list(step.step.get("steers") or []) for step in steps]
    step_index = -1

    async def briefing():
        nonlocal step_index
        step_index += 1
        current = briefings[min(step_index, len(briefings) - 1)]
        return (current.get("project_brief", ""), current.get("project_context", ""),
                current.get("documents_context", ""))

    async def take_steer():
        queue = steers[step_index] if 0 <= step_index < len(steers) else []
        if not queue:
            return None
        return {"steer_id": f"replay-{step_index}", "instruction": queue.pop(0)}

    async def nothing():
        return None

    executor._ensure_project_briefing = briefing
    executor._take_steer = take_steer
    executor._load_open_loops = nothing
    executor._load_project_focus = nothing
    executor._load_working_memory = nothing
    executor._open_loops_text = lambda: inputs.get("open_loops") or ""

    divergence = None
    terminal = None
    with ExitStack() as stack:
        stack.enter_context(patch("core.agent.executor_tools.execute_tool", served))
        stack.enter_context(patch(
            "core.agent.executor.format_document_focus_context",
            lambda *_args, **_kwargs: inputs.get("document_focus_context") or "",
        ))
        now = _recorded_now(inputs)
        stack.enter_context(patch("core.agent.executor.get_now", lambda: now))
        stack.enter_context(patch("core.agent.executor_context.get_now", lambda: now))
        stream = executor.execute(user_timezone=inputs.get("timezone"))
        try:
            async for event in stream:
                if event["event"] in ("response", "clarification", "error"):
                    terminal = event
                divergence = served.divergence or llm.divergence
                if divergence:
                    break
        finally:
            await stream.aclose()

    report = _report(recorded, steps, llm, served, run, terminal, divergence,
                     model=model, tools=tools)
    report["agent_model"] = {"original": recorded.inputs.get("model"), "replay": run.model}
    return report


def _report(recorded, steps, llm, served, run, terminal, divergence, *, model, tools):
    original_steps = [
        {
            "phase": step.step.get("phase"),
            "tool_count": len(step.step.get("tools") or []),
            "prompt_tokens": (step.output or {}).get("prompt_tokens"),
            "calls": [call.get("name") for call in (step.output or {}).get("calls") or []],
        }
        for step in steps
    ]
    replay_steps = [
        {**prompt, "calls": [call.get("name") for call in output.get("calls") or []],
         "error": output.get("error"), "text": (output.get("text") or "")[:300]}
        for prompt, output in zip(llm.prompts, llm.outputs + [{}] * len(llm.prompts))
    ]
    comparison = []
    for index in range(max(len(original_steps), len(replay_steps))):
        before = original_steps[index] if index < len(original_steps) else None
        after = replay_steps[index] if index < len(replay_steps) else None
        before_parts = (before or {}).get("prompt_tokens") or {}
        before_tokens = sum(before_parts.values()) if before else None
        # Runs captured before tool schemas were counted compare without them.
        after_tokens = (
            after["system"] + after["user"]
            + (after["tool_schemas"] if "tool_schemas" in before_parts else 0)
            if after else None
        )
        comparison.append({
            "step": index + 1,
            # The replay's own phase is not observable from the model calls;
            # a replay that answers differently may be in another phase.
            "original_phase": (before or {}).get("phase"),
            "original_tool_count": (before or {}).get("tool_count"),
            "replay_tool_count": (after or {}).get("tool_count"),
            "original_prompt_tokens": before_tokens,
            "replay_prompt_tokens": after_tokens,
            "delta": (
                after_tokens - before_tokens
                if before_tokens is not None and after_tokens is not None else None
            ),
            "original_calls": (before or {}).get("calls"),
            "replay_calls": (after or {}).get("calls"),
            "replay_error": (after or {}).get("error"),
            "replay_text": (after or {}).get("text") or None,
        })
    outcome = recorded.outcome or {}
    status = (
        "diverged" if divergence else
        {"response": "answered", "clarification": "clarification", "error": "failed"}.get(
            (terminal or {}).get("event"), "stopped")
    )
    return {
        "run_id": recorded.run_id,
        "model_mode": model,
        "tool_mode": tools,
        "tiered_tools": run.tiered_tools,
        "question": recorded.inputs.get("question"),
        "capture_truncated": recorded.truncated,
        "original": {
            "status": recorded.status,
            "steps": len(steps),
            "prompt_tokens": sum(
                row["original_prompt_tokens"] or 0 for row in comparison
            ),
            "final_content": outcome.get("final_content"),
        },
        "replay": {
            "status": status,
            "steps": len(llm.prompts),
            "prompt_tokens": sum(row["replay_prompt_tokens"] or 0 for row in comparison),
            "tool_schema_tokens": sum(prompt["tool_schemas"] for prompt in llm.prompts),
            "final_content": run.final_content,
            "recorded_results_served": served.served,
            "calls_not_recorded": served.missing,
            "divergence": divergence,
        },
        "steps": comparison,
    }
