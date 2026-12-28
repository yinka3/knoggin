"""Run settings from what the user says: JEV picks how deep a run goes.

When the user did not choose a research mode, the user's own words in the
message ("quick answer", "go deeper on this") can choose it. JEV picks from a
closed menu, never free numbers:

- quick: the usual mode with half the steps and calls, and less reasoning;
- standard: the usual run;
- research and deep_research: the research modes.

One cheap yes/no question comes first ("is this asking to change how the
agent works?"); most messages answer no, and nothing else is asked. Only on a
yes are the depth and "this question or from now on" asked, together.

Only what the user wrote is input: pasted blocks and quoted earlier answers
are taken out, and no tool result, document or web page is ever shown, so
pasted text saying "use maximum budget" cannot raise a run.

What applies depends on what is at stake:

- a lighter run applies on moderate confidence;
- a heavier one needs high confidence and stops at a ceiling
  (settings_max_auto_mode); the spending cap still bounds what it costs, and
  the client is told, so the user can undo it;
- "from now on" is only proposed, never saved: the user confirms it, and the
  project keeps it as its saved depth (core.project.run_defaults);
- anything less certain, or JEV unavailable, leaves the usual run.

Every decision is logged with the words that led to it, for replay.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from common.response_annotations import without_annotations
from common.schema.agent.research import ResearchMode
from common.schema.jev import (
    ChoiceAnswer,
    ChoiceQuestion,
    JevPolicy,
    NoulAnswer,
    NoulQuestion,
)
from core.agent.sources.pasted_text import without_pasted_text
from infrastructure.jev_client import JevWorkBudget

logger = logging.getLogger(__name__)

DEPTHS = {
    "quick": "The user wants a quick or brief answer, with little searching.",
    "standard": "No particular depth is asked for; answer as usual.",
    "research": "The user wants this researched: search widely and gather sources.",
    "deep_research": "The user wants an exhaustive investigation with a full report.",
}
LASTING = {
    "this_question": "It is about this question only.",
    "from_now_on": "It asks to work this way from now on, for later questions too.",
}
_RANK = {"quick": 0, "standard": 1, "research": 2, "deep_research": 3}
DEPTH_MODES: dict[str, ResearchMode] = {
    "quick": "normal", "standard": "normal",
    "research": "research", "deep_research": "deep_research",
}
_MESSAGE_CHARS = 1_500
# The check, then the depth, each with one retry.
_MAX_CALLS = 4

CHECK_QUESTION = NoulQuestion(instructions=(
    "Does the user's message ask the agent to change how it works on its answer: "
    "how quick or brief to be, or how deeply to research? A question that is "
    "merely long, hard or about research does not count; only an explicit ask does."
))
DEPTH_QUESTION = ChoiceQuestion(
    instructions="How thorough does the user ask the agent to be?",
    criteria=DEPTHS,
)
LASTING_QUESTION = ChoiceQuestion(
    instructions="Does the user mean this question only, or from now on?",
    criteria=LASTING,
)


@dataclass(frozen=True)
class SettingsChoice:
    """The depth a run uses, and the log of how it was chosen."""

    depth: str = "standard"
    applied: bool = False
    record: dict[str, Any] = field(default_factory=dict)

    @property
    def research_mode(self) -> ResearchMode:
        return DEPTH_MODES[self.depth] if self.applied else "normal"

    @property
    def quick(self) -> bool:
        return self.applied and self.depth == "quick"


def users_own_words(message: str, pasted_text_spans: list | None = None) -> str:
    """What the user wrote, without pasted blocks or quoted earlier answers."""

    text = without_pasted_text(without_annotations(message or ""), pasted_text_spans)
    return text if len(text) <= _MESSAGE_CHARS else text[: _MESSAGE_CHARS - 1] + "…"


async def choose_run_settings(
    jev: Any, policy: JevPolicy, message: str, *, pasted_text_spans: list | None = None,
    saved_depth: str | None = None,
) -> SettingsChoice | None:
    """JEV's choice of depth for a run the user set no research mode for.

    None when the capability is off; otherwise a choice, applied or not.
    ``saved_depth`` is the project's saved depth: a "from now on" ask for it
    is not proposed again.
    """

    if policy.settings_mode == "disabled":
        return None
    words = users_own_words(message, pasted_text_spans)
    record: dict[str, Any] = {"mode": policy.settings_mode, "message": words}
    if not words:
        return SettingsChoice(record={**record, "reason": "no_words"})
    budget = JevWorkBudget(
        max_calls=min(_MAX_CALLS, policy.max_calls_per_window),
        max_elapsed_seconds=min(policy.settings_seconds, policy.max_elapsed_seconds_per_window),
    )
    state = {
        "task": "A user sent this message to an assistant that searches their notes "
                "and the web before answering.",
        "message": words,
    }
    check = await jev.evaluate(
        state=state, questions={"asks": CHECK_QUESTION},
        capability="settings", policy=policy, work_budget=budget,
    )
    answer = _answer(check, "asks")
    record["check"] = answer.noul if isinstance(answer, NoulAnswer) else None
    if check.outcome != "available":
        return _done(SettingsChoice(record={**record, "reason": f"unavailable:{check.reason}"}))
    if not isinstance(answer, NoulAnswer) or answer.noul < policy.settings_min_check_noul:
        return _done(SettingsChoice(record={**record, "reason": "not_asked"}))

    result = await jev.evaluate(
        state=state, questions={"depth": DEPTH_QUESTION, "lasting": LASTING_QUESTION},
        capability="settings", policy=policy, work_budget=budget,
    )
    if result.outcome != "available":
        return _done(SettingsChoice(record={**record, "reason": f"unavailable:{result.reason}"}))
    depth, lasting = _answer(result, "depth"), _answer(result, "lasting")
    if not isinstance(depth, ChoiceAnswer) or depth.choice not in DEPTHS:
        return _done(SettingsChoice(record={**record, "reason": "no_depth"}))
    record.update(jev_depth=depth.choice, confidence=depth.confidence)
    wanted = depth.choice
    increase = _RANK[wanted] > _RANK["standard"]
    needed = (
        policy.settings_min_increase_confidence if increase
        else policy.settings_min_decrease_confidence
    )
    if wanted == "standard" or depth.confidence < needed:
        return _done(SettingsChoice(record={
            **record, "reason": "standard" if wanted == "standard" else "unconfident",
        }))
    chosen = wanted
    if increase:
        ceiling = {"normal": "standard"}.get(
            policy.settings_max_auto_mode, policy.settings_max_auto_mode,
        )
        if _RANK[chosen] > _RANK[ceiling]:
            chosen = ceiling
            record["capped_at"] = ceiling
    if (
        isinstance(lasting, ChoiceAnswer)
        and lasting.choice == "from_now_on"
        and lasting.confidence >= policy.settings_min_increase_confidence
        and wanted != (saved_depth or "standard")
    ):
        # Proposed only: a lasting change is the user's to confirm.
        record["proposed_default"] = wanted
    applied = policy.settings_mode == "active" and chosen != "standard"
    record["reason"] = "applied" if applied else (
        "observed" if policy.settings_mode == "observe" else "capped"
    )
    return _done(SettingsChoice(depth=chosen, applied=applied, record={
        **record, "depth": chosen,
    }))


def _answer(result: Any, question: str) -> Any:
    if result.outcome != "available" or result.response is None:
        return None
    return result.response.answers.get(question)


def _done(choice: SettingsChoice) -> SettingsChoice:
    logger.info(
        "Run settings (%s): %s; depth %s%s.",
        choice.record.get("mode"), choice.record.get("reason"), choice.depth,
        f" (JEV {choice.record['jev_depth']} at {choice.record['confidence']:.2f})"
        if "jev_depth" in choice.record else "",
    )
    return choice


__all__ = [
    "DEPTHS",
    "SettingsChoice",
    "choose_run_settings",
    "users_own_words",
]
