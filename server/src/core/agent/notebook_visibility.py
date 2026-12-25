"""Per-question notebook visibility: JEV chooses how much of each record a step shows.

Before an agent step builds its prompt, JEV is asked, for each notebook record
it has not judged for the current question, whether the agent needs it hidden,
shortened, as usual, or in full. Only the rendering changes; the notebook
itself is never modified. JEV sees one summary line per record, never its
full text. The code, not JEV, keeps the safety rules:

- a record a tool returned since the last step shows at least as usual;
- records the answer or research findings cite, the notebook summary names,
  or the agent reopened are never hidden or shortened;
- without a confident answer, a record shows as usual;
- the answer-writing step offers no tool to reopen a record, so it never
  hides or shortens one (it may still show one in full);
- hidden and shortened records stay listed by handle and can be reopened.

A changed question or research plan (a steer, a replan) asks again for
every record. The prompt budget still trims the notebook afterwards.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Callable

from common.schema.jev import ChoiceAnswer, ChoiceQuestion, JevPolicy
from core.agent.notebook_renderer import (
    VISIBILITY_LEVELS,
    VISIBILITY_SECTIONS,
    record_handles,
)
from infrastructure.jev_client import JevWorkBudget

logger = logging.getLogger(__name__)

LEVEL_CRITERIA = {
    "hide": "Not needed for this question at all; listing its handle is enough.",
    "short": "Only what it is and where it came from is needed, not its text.",
    "long": "Its text is needed, as the notebook normally shows it.",
    "full": "Its exact, complete text is needed, for example to quote or check details.",
}
_RANK = {level: rank for rank, level in enumerate(VISIBILITY_LEVELS)}
_SECTION_KIND = {
    "messages": "message",
    "documents": "document passage",
    "episodes": "episode",
    "web_reads": "web page read",
    "file_passages": "project file passage",
    "command_outputs": "command output",
}
_PREVIEW_CHARS = 200
_TITLE_CHARS = 120
_QUESTION_CHARS = 2_000
_PLAN_CHARS = 1_500
_INTENT_CHARS = 600
# Room for the request envelope around the state and questions.
_ENVELOPE_BYTES = 512


def _clip(text: object, limit: int) -> str:
    text = " ".join(str(text or "").split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _record_text(section: str, record: dict[str, Any]) -> tuple[str, str]:
    """A record's title and its text."""

    if section == "episodes":
        return "", str(record.get("summary") or "")
    title = (
        record.get("title") or record.get("document_name") or record.get("original_name")
        or record.get("relative_path") or record.get("command") or ""
    )
    text = record.get("message") or record.get("content") or record.get("excerpt") or ""
    if not text and isinstance(record.get("context"), list):
        text = " ".join(
            str(entry.get("content") or "")
            for entry in record["context"] if isinstance(entry, dict)
        )
    return str(title), str(text)


def describe_calls(calls: list[Any]) -> str:
    """The agent's last stated intent: the tool calls it just made."""

    parts = []
    for call in calls:
        arguments = json.dumps(getattr(call, "args", {}) or {}, default=str, sort_keys=True)
        parts.append(f"{getattr(call, 'name', '')} {_clip(arguments, 200)}")
    return _clip("; ".join(parts), _INTENT_CHARS)


@dataclass
class StepVisibility:
    """The levels one step renders with, by record reference, and its log."""

    levels: dict[str, str]
    report: dict[str, Any]


@dataclass
class _Judgment:
    level: str
    confidence: float | None
    source: str  # "jev", "unconfident", or "unavailable:<reason>"


@dataclass
class NotebookVisibility:
    """Visibility levels for one agent run."""

    jev: Any
    policy: JevPolicy
    token_counter: Callable[[str], int] | None = None
    _calls_left: int = field(init=False)
    _scope_key: str | None = field(default=None, init=False)
    _judged: dict[str, _Judgment] = field(default_factory=dict, init=False)
    _first_step: dict[str, int] = field(default_factory=dict, init=False)
    _tokens: dict[str, tuple[int, int]] = field(default_factory=dict, init=False)
    _step: int = field(default=0, init=False)
    _calls: int = field(default=0, init=False)
    # Records some step hid or shortened, to measure how often the agent
    # needed one back (a false hide).
    _shown_briefly: set[str] = field(default_factory=set, init=False)

    def __post_init__(self) -> None:
        self._calls_left = self.policy.visibility_max_calls_per_run

    async def levels_for_step(self, run: Any, *, phase: str, intent: str) -> StepVisibility:
        self._step += 1
        fresh = run.take_fresh_references()
        records = [
            (reference, section, record)
            for section in VISIBILITY_SECTIONS
            for reference, record in run.notebook.section_records(section)
        ]
        for reference, _, _ in records:
            self._first_step.setdefault(reference, self._step)
        report: dict[str, Any] = {"step": self._step, "phase": phase}
        if phase not in ("EXECUTE", "SYNTHESIZE") or not records:
            return StepVisibility({}, report)

        question = _clip(run.user_query, _QUESTION_CHARS)
        plan = _clip(
            " ".join(
                f"{number}. {item}"
                for number, item in enumerate(run.research_subquestions, 1)
            ),
            _PLAN_CHARS,
        )
        scope_key = hashlib.sha1(f"{question}\n{plan}".encode()).hexdigest()
        if scope_key != self._scope_key:
            if self._scope_key is not None:
                report["rescored"] = True
            self._scope_key = scope_key
            self._judged.clear()

        handles = record_handles(
            run.notebook, local_uuid_references=run.short_uuid_references,
        )
        todo = [item for item in records if item[0] not in self._judged]
        calls_before = self._calls
        decisions: list[dict[str, Any]] = []
        if todo:
            decisions = await self._judge(
                todo, handles, question=question, plan=plan, intent=intent,
            )

        pinned = self._pinned(run)
        levels: dict[str, str] = {}
        for reference, _, _ in records:
            judgment = self._judged.get(reference)
            level = judgment.level if judgment is not None else "long"
            if (reference in fresh or reference in pinned) and _RANK[level] < _RANK["long"]:
                level = "long"
            if phase == "SYNTHESIZE" and _RANK[level] < _RANK["long"]:
                level = "long"
            levels[reference] = level
        self._shown_briefly.update(
            reference for reference, level in levels.items() if level in ("hide", "short")
        )

        usual = shown = 0
        for reference, section, record in records:
            long_tokens = self._token_estimate(reference, section, record)
            usual += long_tokens
            shown += {
                "hide": 0,
                "short": min(long_tokens, _PREVIEW_CHARS // 4 + 8),
                "long": long_tokens,
                "full": long_tokens,
            }[levels[reference]]
        counts = Counter(levels.values())
        report.update({
            "jev_calls": self._calls - calls_before,
            "decisions": decisions,
            "levels": {
                reference: level for reference, level in levels.items() if level != "long"
            },
            "handles": {
                reference: handles.get(reference, reference)
                for reference, level in levels.items() if level != "long"
            },
            "counts": {level: counts.get(level, 0) for level in VISIBILITY_LEVELS},
            "record_tokens_usual": usual,
            "record_tokens_shown": shown,
        })
        if decisions or report["levels"]:
            logger.info(
                "Notebook visibility step %s (%s): %s new judgments in %s JEV calls; "
                "levels %s; about %s of %s record tokens shown.",
                self._step, phase, len(decisions), report["jev_calls"],
                report["counts"], shown, usual,
            )
        return StepVisibility(levels, report)

    def summary(self, run: Any) -> dict[str, Any]:
        """For the run's capture: JEV calls, and how many brief records came back."""

        return {
            "jev_calls": self._calls,
            "records_shown_briefly": len(self._shown_briefly),
            "reopened_after_brief": len(self._shown_briefly & set(run.reopened_references)),
            "reopened": len(run.reopened_references),
        }

    def _pinned(self, run: Any) -> set[str]:
        notebook = run.notebook
        pinned = set(run.cited_references) | set(run.reopened_references)
        pinned.update(notebook.summary.references)
        for finding in run.findings:
            for source in finding.get("sources") or []:
                for name in str(source.get("reference") or "").split(","):
                    reference = notebook.resolve_reference(name.strip())
                    if reference is not None:
                        pinned.add(reference)
        return pinned

    def _token_estimate(self, reference: str, section: str, record: dict[str, Any]) -> int:
        title, text = _record_text(section, record)
        size = len(title) + len(text)
        cached = self._tokens.get(reference)
        if cached is not None and cached[0] == size:
            return cached[1]
        content = f"{title} {text}"
        tokens = (
            self.token_counter(content) if self.token_counter is not None
            else max(1, len(content) // 4)
        )
        self._tokens[reference] = (size, tokens)
        return tokens

    def _digest(self, reference: str, section: str, record: dict[str, Any], handle: str):
        title, text = _record_text(section, record)
        digest = {
            "handle": handle,
            "kind": _SECTION_KIND[section],
            "preview": _clip(text, _PREVIEW_CHARS),
            "tokens": self._token_estimate(reference, section, record),
            "added_at_step": self._first_step.get(reference, self._step),
        }
        if title:
            digest["title"] = _clip(title, _TITLE_CHARS)
        return digest

    @staticmethod
    def _question(handle: str) -> ChoiceQuestion:
        return ChoiceQuestion(
            instructions=(
                f"How much of notebook record {handle} must the agent see in its "
                "next step to answer the question?"
            ),
            criteria=LEVEL_CRITERIA,
        )

    def _batches(self, todo, handles, base_state):
        """Batches that fit the policy's question count and request size."""

        limit = self.policy.max_request_bytes - _ENVELOPE_BYTES
        batch: list[tuple[str, str, dict[str, Any], dict[str, Any]]] = []

        def size(items) -> int:
            body = {
                "model": self.policy.model,
                "state": {**base_state, "records": [item[3] for item in items]},
                "questions": {
                    item[3]["handle"]: self._question(item[3]["handle"]).model_dump()
                    for item in items
                },
            }
            return len(json.dumps(body, ensure_ascii=False).encode("utf-8"))

        for reference, section, record in todo:
            handle = handles.get(reference, reference)
            entry = (reference, section, record, self._digest(reference, section, record, handle))
            if batch and (
                len(batch) >= self.policy.max_questions_per_request
                or size([*batch, entry]) > limit
            ):
                yield batch
                batch = []
            batch.append(entry)
        if batch:
            yield batch

    async def _judge(self, todo, handles, *, question: str, plan: str, intent: str):
        if self._calls_left < 1:
            return []
        budget = JevWorkBudget(
            max_calls=min(self._calls_left, self.policy.max_calls_per_window),
            max_elapsed_seconds=min(
                self.policy.visibility_step_seconds,
                self.policy.max_elapsed_seconds_per_window,
            ),
        )
        base_state = {
            "task": (
                "An agent is answering a question from the records in its notebook. "
                "Decide how much of each record it needs to see for its next step."
            ),
            "question": question,
            "plan": plan,
            "last_intent": intent,
        }
        decisions = []
        for batch in self._batches(todo, handles, base_state):
            if budget.calls >= budget.max_calls or budget.remaining_seconds() <= 0:
                break  # Unjudged records show as usual and are asked about later.
            used_before = budget.calls
            result = await self.jev.evaluate(
                state={**base_state, "records": [entry[3] for entry in batch]},
                questions={entry[3]["handle"]: self._question(entry[3]["handle"])
                           for entry in batch},
                capability="visibility",
                policy=self.policy,
                work_budget=budget,
            )
            spent = budget.calls - used_before
            self._calls += spent
            self._calls_left -= spent
            answers = (
                result.response.answers
                if result.outcome == "available" and result.response is not None else {}
            )
            for reference, _, _, digest in batch:
                answer = answers.get(digest["handle"])
                if result.outcome != "available":
                    judgment = _Judgment("long", None, f"unavailable:{result.reason}")
                elif (
                    isinstance(answer, ChoiceAnswer)
                    and answer.choice in LEVEL_CRITERIA
                    and answer.confidence >= self.policy.visibility_min_choice_confidence
                ):
                    judgment = _Judgment(answer.choice, answer.confidence, "jev")
                else:
                    judgment = _Judgment(
                        "long",
                        answer.confidence if isinstance(answer, ChoiceAnswer) else None,
                        "unconfident",
                    )
                self._judged[reference] = judgment
                decisions.append({
                    "reference": reference,
                    "handle": digest["handle"],
                    "jev_choice": answer.choice if isinstance(answer, ChoiceAnswer) else None,
                    "confidence": judgment.confidence,
                    "level": judgment.level,
                    "source": judgment.source,
                })
            if self._calls_left < 1:
                break
        return decisions


class RecordedVisibility:
    """A replay's visibility: the levels each step of the original run used."""

    def __init__(self, steps: list[dict[str, Any] | None]) -> None:
        self._steps = steps
        self._step = 0

    async def levels_for_step(self, run: Any, *, phase: str, intent: str) -> StepVisibility:
        run.take_fresh_references()
        recorded = self._steps[self._step] if self._step < len(self._steps) else None
        self._step += 1
        levels = dict((recorded or {}).get("levels") or {})
        return StepVisibility(levels, {**(recorded or {}), "replayed": True})

    def summary(self, run: Any) -> dict[str, Any]:
        return {"replayed": True, "reopened": len(run.reopened_references)}


__all__ = [
    "LEVEL_CRITERIA",
    "NotebookVisibility",
    "RecordedVisibility",
    "StepVisibility",
    "describe_calls",
]
