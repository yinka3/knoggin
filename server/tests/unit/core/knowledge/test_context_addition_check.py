from uuid import uuid4

import pytest

from common.conf.domain_config import DomainConfig
from common.schema.context import (
    AssertionKind,
    ContextAdd,
    ContextBlockRecord,
    ContextReplace,
    ContextRevisionOrigin,
    ContextSnapshot,
    LLMContextAdditionChecks,
    LLMContextUpdate,
)
from core.knowledge.context.addition_check import ContextAdditionChecker
from core.knowledge.context.updater import ContextUpdater

pytestmark = [pytest.mark.unit, pytest.mark.no_network]


def _block(markdown, *, section="current_state", kind=AssertionKind.AGENT_DERIVED):
    return ContextBlockRecord(
        block_id=uuid4(), project_id="project-1", section_key=section,
        markdown=markdown, content_hash="a" * 64, assertion_kind=kind,
    )


def _add(markdown, *, section="current_state", evidence="M1"):
    return ContextAdd(
        section_key=section, markdown=markdown, evidence=[{"handle": evidence}],
    )


class _ScriptedLLM:
    """Returns each scripted response in turn and records every call."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    async def generate_structured(self, **kwargs):
        self.calls.append(kwargs)
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def _checks(*checks):
    return LLMContextAdditionChecks.model_validate({"checks": list(checks)})


async def test_a_newer_state_of_a_fact_replaces_it_and_keeps_what_is_still_true():
    blocks = {
        "C1": _block("Lives in Boston with Sam and their two cats."),
        "C2": _block("Works as a nurse at Mass General."),
        "C3": _block("Prefers tea.", section="preferences"),
    }
    update = LLMContextUpdate(operations=[_add("Moved to Denver in March 2026.")])
    llm = _ScriptedLLM(_checks({
        "new": "N1", "replaces": "C1",
        "markdown": "Moved to Denver in March 2026 with Sam and their two cats.",
    }))
    checker = ContextAdditionChecker(llm=llm, model="anthropic/claude-haiku-5.5")

    checked, replaced = await checker.check(user_name="ada", output=update, blocks=blocks)

    assert replaced == ("C1",)
    [operation] = checked.operations
    assert isinstance(operation, ContextReplace) and operation.target.handle == "C1"
    assert operation.markdown == "Moved to Denver in March 2026 with Sam and their two cats."
    assert [item.handle for item in operation.evidence] == ["M1"]
    call = llm.calls[0]
    assert call["response_model"] is LLMContextAdditionChecks
    assert call["model"] == "anthropic/claude-haiku-5.5" and call["temperature"] == 0.0
    assert "CANDIDATES are existing blocks" in call["system"]
    # Only blocks in the new block's section are shown.
    assert "[C1]" in call["user"] and "[C2]" in call["user"] and "[C3]" not in call["user"]


async def test_no_call_when_no_addition_has_a_block_to_compare():
    blocks = {
        "C1": _block("Ada wrote this note.", kind=AssertionKind.HUMAN_ASSERTED),
        "C2": _block("The old plan."),
        "C3": _block("A secret.", section="preferences"),
    }
    update = LLMContextUpdate.model_validate({
        "operations": [
            {"operation": "add", "section_key": "open_questions", "markdown": "New thread.",
             "evidence": [{"handle": "M1"}]},
            {"operation": "replace", "section_key": "current_state", "target": "C2",
             "markdown": "The new plan.", "evidence": [{"handle": "M1"}]},
            {"operation": "add", "section_key": "current_state", "markdown": "Another.",
             "evidence": [{"handle": "M1"}]},
            {"operation": "add", "section_key": "preferences", "markdown": "Likes tea.",
             "evidence": [{"handle": "M1"}]},
        ],
        "forget": [{"values": ["secret"], "evidence": ["M1"], "blocks": ["C3"]}],
    })
    llm = _ScriptedLLM()

    # A user-written block is the user's to change; a block another edit or
    # a forget already changes is not offered again.
    checked, replaced = await ContextAdditionChecker(llm=llm).check(
        user_name="ada", output=update, blocks=blocks
    )

    assert checked is update and replaced == () and llm.calls == []


async def test_a_decision_outside_the_candidates_or_reusing_one_is_ignored():
    blocks = {"C1": _block("Drinks whole milk."), "C2": _block("Owns a bike.", section="preferences")}
    update = LLMContextUpdate(operations=[
        _add("Switched to oat milk."),
        _add("Drinks two coffees a day."),
    ])
    llm = _ScriptedLLM(_checks(
        {"new": "N1", "replaces": "C1", "markdown": "Switched to oat milk."},
        {"new": "N1", "replaces": "C1"},  # a second answer for N1
        {"new": "N2", "replaces": "C1"},  # C1 is already taken
        {"new": "N3", "replaces": "C1"},  # no such new block
        {"new": "bad"},  # malformed, dropped alone
    ))

    checked, replaced = await ContextAdditionChecker(llm=llm).check(
        user_name="ada", output=update, blocks=blocks
    )

    assert replaced == ("C1",)
    assert [type(operation) for operation in checked.operations] == [ContextReplace, ContextAdd]

    # A candidate from another section is refused.
    update = LLMContextUpdate(operations=[_add("Switched to oat milk.")])
    llm = _ScriptedLLM(_checks({"new": "N1", "replaces": "C2", "markdown": "x"}))
    checked, replaced = await ContextAdditionChecker(llm=llm).check(
        user_name="ada", output=update, blocks=blocks
    )
    assert checked is update and replaced == ()


async def test_a_failed_or_undecided_check_keeps_the_additions():
    blocks = {"C1": _block("Has a dog named Rex.")}
    update = LLMContextUpdate(operations=[_add("Rex is a beagle.")])

    for response in (RuntimeError("model unavailable"), _checks({"new": "N1", "replaces": None})):
        checked, replaced = await ContextAdditionChecker(llm=_ScriptedLLM(response)).check(
            user_name="ada", output=update, blocks=blocks
        )
        assert checked is update and replaced == ()

    # Without markdown, the new block's own text replaces the old one.
    checked, _ = await ContextAdditionChecker(
        llm=_ScriptedLLM(_checks({"new": "N1", "replaces": "C1", "markdown": "  "}))
    ).check(user_name="ada", output=update, blocks=blocks)
    assert checked.operations[0].markdown == "Rex is a beagle."


async def test_candidates_most_alike_come_first_and_are_capped():
    blocks = {
        "C1": _block("Plays tennis on Sundays."),
        "C2": _block("The kitchen renovation is planned for spring."),
        "C3": _block("Reads mystery novels."),
    }
    update = LLMContextUpdate(operations=[_add("The kitchen renovation finished in June.")])

    [addition] = ContextAdditionChecker(llm=None, max_candidates=2).additions(update, blocks)

    assert addition.candidates[0] == "C2" and len(addition.candidates) == 2


async def test_the_updater_saves_the_replace_so_the_old_fact_is_gone():
    old = _block("The project runs only on a laptop.")
    snapshot = ContextSnapshot(
        revision_id=uuid4(), project_id="project-1", revision_number=1,
        origin=ContextRevisionOrigin.CONVERSATION, domain_version=1,
        content_hash="b" * 64, blocks=[old],
    )
    llm = _ScriptedLLM(
        LLMContextUpdate(operations=[_add("The project moved to a cloud server.")]),
        _checks({"new": "N1", "replaces": "C1", "markdown": "The project moved to a cloud server."}),
    )
    updater = ContextUpdater(
        llm=llm, addition_checker=ContextAdditionChecker(llm=llm, model="check-model"),
    )

    result = await updater.update(
        user_name="ada", project_id="project-1",
        domain=DomainConfig(version=1, topics=(), entity_types=()).compile(),
        snapshot=snapshot,
        messages=[{
            "message_id": 11, "session_id": "session-1", "role": "user",
            "content": "We moved the project to a cloud server.", "timestamp_ms": 100,
        }],
        assistant_source_refs=[], earlier_episodes=[], budget_tokens=40_000,
    )

    [block] = result.materialization.blocks
    assert block.markdown == "The project moved to a cloud server."
    assert block.supersedes_block_id == old.block_id
    assert [call["model"] for call in llm.calls] == [None, "check-model"]
