from uuid import uuid4

import pytest
from pydantic import ValidationError

from common.conf.domain_config import DomainConfig
from common.schema.context import (
    AssertionKind,
    ContextAdd,
    ContextBlockRecord,
    ContextDelete,
    ContextReplace,
    ContextRevisionOrigin,
    ContextSnapshot,
    LLMContextUpdate,
)
from common.schema.episode.models import EpisodeCard
from core.knowledge.context.updater import ContextUpdateBuild, ContextUpdater


def _domain():
    return DomainConfig(version=1, topics=(), entity_types=()).compile()


def _snapshot() -> ContextSnapshot:
    block = ContextBlockRecord(
        block_id=uuid4(),
        project_id="project-1",
        section_key="current_state",
        markdown="The prior state.",
        content_hash="a" * 64,
        assertion_kind=AssertionKind.AGENT_DERIVED,
    )
    return ContextSnapshot(
        revision_id=uuid4(),
        project_id="project-1",
        revision_number=1,
        origin=ContextRevisionOrigin.CONVERSATION,
        domain_version=1,
        content_hash="b" * 64,
        blocks=[block],
    )


def _messages():
    return [
        {
            "message_id": 11,
            "session_id": "session-1",
            "role": "user",
            "content": "I prefer a local-only project.",
            "timestamp_ms": 100,
        },
        {
            "message_id": 12,
            "session_id": "session-1",
            "role": "assistant",
            "content": "The document says the project is local-only.",
            "timestamp_ms": 120,
        },
    ]


def _source_refs(source_id):
    return [
        {
            "source_ref_id": str(source_id),
            "message_id": 12,
            "session_id": "session-1",
            "source_kind": "text_document",
            "locator": {"line": 4},
            "excerpt": "This project runs locally.",
        }
    ]


def _build(*, earlier_episodes=(), budget_tokens=40_000):
    source_id = uuid4()
    return ContextUpdateBuild(
        project_id="project-1",
        domain=_domain(),
        snapshot=_snapshot(),
        messages=_messages(),
        assistant_source_refs=_source_refs(source_id),
        earlier_episodes=list(earlier_episodes),
        budget_tokens=budget_tokens,
    ), source_id


def _assert_rejected(result, reason):
    """An invalid model operation is dropped, never applied or fatal."""

    assert result.materialization is None
    assert len(result.rejected_operations) == 1
    assert reason in result.rejected_operations[0]


@pytest.mark.unit
@pytest.mark.no_network
def test_context_updater_derives_user_block_time_and_persists_only_user_support():
    build, _ = _build()

    result = build.apply(
        LLMContextUpdate(
            operations=[
                ContextAdd(
                    section_key="preferences",
                    markdown="Keep the project local-only.",
                    assertion_kind=AssertionKind.USER_ASSERTED,
                    user_quote="I prefer a local-only project",
                    evidence=[{"handle": "M1"}],
                )
            ],
            edit_summary="Recorded local-only preference",
        )
    )

    assert result.materialization is not None
    added = next(
        block
        for block in result.materialization.blocks
        if block.section_key == "preferences"
    )
    assert added.source_time_ms == 100
    assert added.assertion_kind is AssertionKind.USER_ASSERTED
    assert [(support.message_id, support.support_kind.value) for support in result.materialization.supports] == [
        (11, "user_message")
    ]
    brief = build.evidence_brief()
    assert "[M1]" in brief and "[S1] owner=M2" in brief
    assert "C1" in brief


@pytest.mark.unit
@pytest.mark.no_network
def test_source_grounded_blocks_require_assistant_source_handles_and_keep_owner():
    build, source_id = _build()

    result = build.apply(
        LLMContextUpdate(
            operations=[
                ContextAdd(
                    section_key="current_state",
                    markdown="The source confirms local-only operation.",
                    assertion_kind=AssertionKind.SOURCE_GROUNDED,
                    evidence=[{"handle": "S1"}],
                )
            ]
        )
    )

    assert result.materialization is not None
    assert [(support.message_id, support.source_ref_id) for support in result.materialization.supports] == [
        (12, source_id)
    ]
    assert result.materialization.blocks[-1].source_time_ms == 120

    rejected = build.apply(
        LLMContextUpdate(
            operations=[
                ContextAdd(
                    section_key="current_state",
                    markdown="Unsupported assistant claim.",
                    assertion_kind=AssertionKind.SOURCE_GROUNDED,
                    evidence=[{"handle": "M2"}],
                )
            ]
        )
    )
    _assert_rejected(rejected, "assistant source")


@pytest.mark.unit
@pytest.mark.no_network
def test_clarification_questions_cannot_establish_context_without_other_evidence():
    messages = _messages()
    messages[1]["exchange_outcome"] = "clarification"
    source_id = uuid4()
    build = ContextUpdateBuild(
        project_id="project-1",
        domain=_domain(),
        snapshot=_snapshot(),
        messages=messages,
        assistant_source_refs=_source_refs(source_id),
        budget_tokens=40_000,
    )

    result = build.apply(
        LLMContextUpdate(
            operations=[
                ContextAdd(
                    section_key="current_state",
                    markdown="The user has a local-only project.",
                    assertion_kind=AssertionKind.AGENT_DERIVED,
                    evidence=[{"handle": "M1"}, {"handle": "M2"}],
                )
            ]
        )
    )

    assert result.materialization is not None
    assert result.materialization.blocks[-1].source_time_ms == 100
    assert [
        (support.message_id, support.support_kind.value)
        for support in result.materialization.supports
    ] == [(11, "user_message")]
    assert "kind=clarification_question" in build.evidence_brief()

    clarification_only = ContextUpdateBuild(
        project_id="project-1",
        domain=_domain(),
        snapshot=_snapshot(),
        messages=[messages[1]],
        assistant_source_refs=[],
        budget_tokens=40_000,
    )
    rejected = clarification_only.apply(
        LLMContextUpdate(
            operations=[
                ContextAdd(
                    section_key="current_state",
                    markdown="The project is local-only.",
                    assertion_kind=AssertionKind.AGENT_DERIVED,
                    evidence=[{"handle": "M1"}],
                )
            ]
        )
    )
    _assert_rejected(rejected, "Clarification questions alone")


@pytest.mark.unit
@pytest.mark.no_network
def test_model_contract_drops_only_the_edits_that_break_its_rules():
    valid = {"operation": "add", "section_key": "current_state",
             "markdown": "Kept.", "evidence": [{"handle": "M1"}]}
    update = LLMContextUpdate.model_validate({"operations": [
        valid,
        {**valid, "markdown": "Missing evidence.", "evidence": []},
        {**valid, "markdown": "Not a model capability.",
         "assertion_kind": "human_asserted"},
        {**valid, "markdown": "Kept without its model-set source time.",
         "source_time_ms": 1},
        {**valid, "markdown": "Malformed handle.", "evidence": [{"handle": "msg1"}]},
        {**valid, "markdown": "Repeated handle.",
         "evidence": [{"handle": "M1"}, {"handle": "M1"}]},
        {**valid, "operation": "rename"},
    ]})

    assert [operation.markdown for operation in update.operations] == [
        "Kept.",
        "Kept without its model-set source time.",
    ]
    # The server computes source time; a model-set value is discarded.
    assert update.operations[1].source_time_ms is None


@pytest.mark.unit
@pytest.mark.no_network
def test_late_evidence_cannot_replace_newer_context_and_oversized_output_fails_closed():
    snapshot = _snapshot()
    snapshot.blocks[0] = snapshot.blocks[0].model_copy(update={"source_time_ms": 200})
    source_id = uuid4()
    build = ContextUpdateBuild(
        project_id="project-1",
        domain=_domain(),
        snapshot=snapshot,
        messages=_messages(),
        assistant_source_refs=_source_refs(source_id),
        budget_tokens=40_000,
    )
    rejected = build.apply(
        LLMContextUpdate(
            operations=[
                ContextReplace(
                    section_key="current_state",
                    target={"handle": "C1"},
                    markdown="Late older evidence must not win.",
                    evidence=[{"handle": "M1"}],
                )
            ]
        )
    )
    _assert_rejected(rejected, "older or untimed")
    with pytest.raises(ValidationError, match="100000"):
        LLMContextUpdate(
            operations=[
                ContextAdd(
                    section_key="current_state",
                    markdown="x" * 50_000,
                    evidence=[{"handle": "M1"}],
                ),
                ContextAdd(
                    section_key="active_work",
                    markdown="x" * 50_000,
                    evidence=[{"handle": "M1"}],
                ),
                ContextAdd(
                    section_key="preferences",
                    markdown="x",
                    evidence=[{"handle": "M1"}],
                ),
            ]
        )


class _CapturingLLM:
    def __init__(self, response):
        self.response = response
        self.calls = []

    async def generate_structured(self, **kwargs):
        self.calls.append(kwargs)
        return self.response


@pytest.mark.unit
@pytest.mark.no_network
async def test_context_updater_uses_the_structured_contract_and_server_prompt():
    response = LLMContextUpdate()
    llm = _CapturingLLM(response)
    updater = ContextUpdater(llm=llm)

    result = await updater.update(
        user_name="ada",
        project_id="project-1",
        domain=_domain(),
        snapshot=_snapshot(),
        messages=_messages(),
        assistant_source_refs=[],
        earlier_episodes=[],
        budget_tokens=40_000,
    )

    assert result.materialization is None
    assert llm.calls[0]["response_model"] is LLMContextUpdate
    assert "EARLIER EPISODES are background" in llm.calls[0]["system"]
    assert llm.calls[0]["temperature"] == 0.0
    assert llm.calls[0]["model"] is None


@pytest.mark.unit
@pytest.mark.no_network
async def test_context_updater_calls_its_configured_model():
    llm = _CapturingLLM(LLMContextUpdate())
    updater = ContextUpdater(llm=llm, model="anthropic/claude-sonnet-5.5")

    await updater.update(
        user_name="ada", project_id="project-1", domain=_domain(),
        snapshot=_snapshot(), messages=_messages(), assistant_source_refs=[],
        earlier_episodes=[], budget_tokens=40_000,
    )

    assert llm.calls[0]["model"] == "anthropic/claude-sonnet-5.5"


@pytest.mark.unit
@pytest.mark.no_network
def test_one_invalid_operation_does_not_discard_valid_operations():
    build, _ = _build()

    result = build.apply(
        LLMContextUpdate(
            operations=[
                ContextAdd(
                    section_key="current_state",
                    markdown="Unknown evidence cannot ground this.",
                    evidence=[{"handle": "M99"}],
                ),
                ContextReplace(
                    section_key="current_state",
                    target={"handle": "C9"},
                    markdown="There is no ninth block.",
                    evidence=[{"handle": "M1"}],
                ),
                ContextAdd(
                    section_key="current_state",
                    markdown="The user prefers a local-only project.",
                    assertion_kind=AssertionKind.USER_ASSERTED,
                    user_quote="I prefer a local-only project.",
                    evidence=[{"handle": "M1"}],
                ),
            ]
        )
    )

    assert result.materialization is not None
    # A replace of a block that does not exist keeps its text as a new block.
    assert [block.markdown for block in result.materialization.blocks] == [
        "The prior state.",
        "There is no ninth block.",
        "The user prefers a local-only project.",
    ]
    assert [support.message_id for support in result.materialization.supports] == [11, 11]
    assert len(result.rejected_operations) == 1
    assert "unknown evidence M99" in result.rejected_operations[0]


def _note_build(*, note_time_ms):
    """C1 is a user note written at ``note_time_ms``; M1 is sent at 100."""

    snapshot = _snapshot()
    note = snapshot.blocks[0].model_copy(update={
        "markdown": "I water the garden every morning.",
        "assertion_kind": AssertionKind.HUMAN_ASSERTED,
        "source_time_ms": note_time_ms,
    })
    snapshot.blocks[0] = note
    return ContextUpdateBuild(
        project_id="project-1",
        domain=_domain(),
        snapshot=snapshot,
        messages=_messages(),
        assistant_source_refs=[],
        budget_tokens=40_000,
    ), note


def _replace_note(markdown="I water the garden in the evening now."):
    return ContextReplace(
        section_key="current_state",
        target={"handle": "C1"},
        markdown=markdown,
        evidence=[{"handle": "M1"}],
    )


@pytest.mark.unit
@pytest.mark.no_network
def test_a_newer_chat_proposes_a_change_to_a_user_note_instead_of_making_it():
    build, note = _note_build(note_time_ms=50)

    result = build.apply(LLMContextUpdate(operations=[
        _replace_note(),
        ContextDelete(section_key="current_state", target={"handle": "C1"},
                      evidence=[{"handle": "M1"}]),
    ]))

    assert result.materialization is None  # the note is unchanged
    [proposal] = result.note_proposals
    assert (proposal.block_id, proposal.markdown) == (
        note.block_id, "I water the garden in the evening now.")
    assert proposal.current_markdown == note.markdown
    assert proposal.messages == ((11, "session-1"),)
    # One proposal per note per update.
    assert "one proposed change" in result.rejected_operations[0]


@pytest.mark.unit
@pytest.mark.no_network
def test_an_older_chat_cannot_change_a_user_note_but_its_facts_are_kept():
    build, note = _note_build(note_time_ms=500)

    result = build.apply(LLMContextUpdate(operations=[
        _replace_note("The project is local-only."),
        ContextDelete(section_key="current_state", target={"handle": "C1"},
                      evidence=[{"handle": "M1"}]),
    ]))

    assert result.note_proposals == ()
    assert result.materialization is not None
    assert [block.markdown for block in result.materialization.blocks] == [
        note.markdown, "The project is local-only.",
    ]
    assert "cannot remove a user note" in result.rejected_operations[0]


@pytest.mark.unit
@pytest.mark.no_network
def test_a_note_named_in_a_forget_request_is_left_to_the_forget():
    build, _note = _note_build(note_time_ms=50)

    result = build.apply(LLMContextUpdate(
        operations=[ContextDelete(section_key="current_state", target={"handle": "C1"},
                                  evidence=[{"handle": "M1"}])],
        forget=[{"values": ["garden"], "evidence": [{"handle": "M1"}],
                 "blocks": [{"handle": "C1"}]}],
    ))

    assert result.note_proposals == () and result.rejected_operations == ()
    assert result.forget_requests[0].block_ids == (_note.block_id,)


@pytest.mark.unit
@pytest.mark.no_network
def test_brief_names_the_section_keys_the_model_must_return():
    build = ContextUpdateBuild(
        project_id="project-1",
        domain=_domain(),
        snapshot=None,
        messages=_messages(),
        assistant_source_refs=[],
        budget_tokens=40_000,
    )

    brief = build.evidence_brief()

    for section in _domain().context_sections:
        assert f"- {section.key}: {section.title}" in brief



def _kinds(result):
    return [
        (block.markdown, block.assertion_kind) for block in result.materialization.blocks
        if block.markdown.startswith("Claim:")
    ]


@pytest.mark.unit
@pytest.mark.no_network
def test_a_user_claim_needs_the_users_own_words():
    build, _ = _build()

    result = build.apply(LLMContextUpdate(operations=[
        # The user's words, quoted with different spacing and case.
        ContextAdd(section_key="preferences", markdown="Claim: local only.",
                   assertion_kind=AssertionKind.USER_ASSERTED,
                   user_quote="i prefer a  LOCAL-ONLY project", evidence=[{"handle": "M1"}]),
        # The agent's words, cited beside the user's message.
        ContextAdd(section_key="preferences", markdown="Claim: the document agrees.",
                   assertion_kind=AssertionKind.USER_ASSERTED,
                   user_quote="The document says the project is local-only",
                   evidence=[{"handle": "M1"}, {"handle": "M2"}]),
        # No quote at all.
        ContextAdd(section_key="preferences", markdown="Claim: unquoted.",
                   assertion_kind=AssertionKind.USER_ASSERTED, evidence=[{"handle": "M1"}]),
    ]))

    assert _kinds(result) == [
        ("Claim: local only.", AssertionKind.USER_ASSERTED),
        ("Claim: the document agrees.", AssertionKind.AGENT_DERIVED),
        ("Claim: unquoted.", AssertionKind.AGENT_DERIVED),
    ]
    assert result.rejected_operations == ()



@pytest.mark.unit
@pytest.mark.no_network
def test_a_quote_may_join_pieces_of_the_users_words():
    build, _ = _build()

    result = build.apply(LLMContextUpdate(operations=[
        ContextAdd(section_key="preferences", markdown="Claim: joined pieces.",
                   assertion_kind=AssertionKind.USER_ASSERTED,
                   user_quote="I prefer\n... a local-only project", evidence=[{"handle": "M1"}]),
        ContextAdd(section_key="preferences", markdown="Claim: sentences from two messages.",
                   assertion_kind=AssertionKind.USER_ASSERTED,
                   user_quote="I prefer a local-only project. The document says the project is local-only.",
                   evidence=[{"handle": "M1"}, {"handle": "M2"}]),
        ContextAdd(section_key="preferences", markdown="Claim: one piece is not theirs.",
                   assertion_kind=AssertionKind.USER_ASSERTED,
                   user_quote="I prefer ... the document says so", evidence=[{"handle": "M1"}]),
    ]))

    assert _kinds(result) == [
        ("Claim: joined pieces.", AssertionKind.USER_ASSERTED),
        # The second sentence is the agent's (M2), so the claim is not the user's.
        ("Claim: sentences from two messages.", AssertionKind.AGENT_DERIVED),
        ("Claim: one piece is not theirs.", AssertionKind.AGENT_DERIVED),
    ]


def _earlier_episode(summary="Ada chose Postgres for the project last week."):
    return EpisodeCard(
        episode_id="episode-0", project_id="project-1", summary=summary
    )


@pytest.mark.unit
@pytest.mark.no_network
def test_user_asked_delete_removes_the_block():
    build, _ = _build()

    result = build.apply(LLMContextUpdate.model_validate({"operations": [
        {"operation": "delete", "section_key": "current_state",
         "target": {"handle": "C1"}, "evidence": [{"handle": "M1"}]},
    ]}))

    assert result.rejected_operations == ()
    assert result.materialization.blocks == ()


def _forget(*requests):
    build, _ = _build()
    return build.apply(LLMContextUpdate.model_validate(
        {"operations": [], "forget": list(requests)}
    ))


@pytest.mark.unit
@pytest.mark.no_network
def test_forget_takes_values_quoted_from_the_user_request():
    result = _forget({"values": ["LOCAL-ONLY"], "evidence": [{"handle": "M1"}]})

    assert result.rejected_operations == ()
    assert result.forget_requests[0].values == ("LOCAL-ONLY",)
    assert result.forget_requests[0].message_ids == (11,)


@pytest.mark.unit
@pytest.mark.no_network
def test_forget_takes_values_quoted_from_a_cited_block():
    build, _ = _build()
    result = build.apply(LLMContextUpdate.model_validate({"forget": [{
        "values": ["prior state"], "evidence": [{"handle": "M1"}],
        "blocks": [{"handle": "C1"}],
    }]}))

    assert result.forget_requests[0].values == ("prior state",)
    # The block's messages are forgotten too, whatever words they used.
    assert result.forget_requests[0].block_ids == (build.snapshot.blocks[0].block_id,)


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(("request_", "reason"), [
    # The model named something the user never said: that history stays.
    ({"values": ["Postgres"], "evidence": [{"handle": "M1"}]},
     "forget values must be quoted from the request or a cited block"),
    ({"values": ["local-only"], "evidence": [{"handle": "M2"}]},
     "only a user message can ask to forget"),
    ({"values": ["local-only"], "evidence": [{"handle": "M1"}],
      "blocks": [{"handle": "C9"}]},
     "forget references an unknown Context block"),
])
def test_forget_is_rejected_unless_the_user_named_it(request_, reason):
    result = _forget(request_)

    assert result.forget_requests == ()
    assert result.rejected_operations == (reason,)


@pytest.mark.unit
@pytest.mark.no_network
def test_a_malformed_forget_request_is_dropped_alone():
    update = LLMContextUpdate.model_validate({"forget": [
        {"values": ["ab"], "evidence": [{"handle": "M1"}]},
        {"values": ["local-only"], "evidence": [{"handle": "M1"}]},
    ]})

    assert [request.values for request in update.forget] == [["local-only"]]


@pytest.mark.unit
@pytest.mark.no_network
def test_bare_handles_cite_like_handle_objects():
    # Some models write "M1" where the schema asks for {"handle": "M1"}.
    build, _ = _build()
    result = build.apply(LLMContextUpdate.model_validate({"operations": [
        {"operation": "delete", "section_key": "current_state",
         "target": "C1", "evidence": ["M1"]},
    ]}))

    assert result.rejected_operations == ()
    assert result.materialization.blocks == ()


@pytest.mark.unit
@pytest.mark.no_network
def test_a_forget_request_listed_among_edits_is_kept():
    build, _ = _build()
    result = build.apply(LLMContextUpdate.model_validate({"operations": [
        {"operation": "forget", "values": ["LOCAL-ONLY"], "evidence": ["M1"]},
    ]}))

    assert result.rejected_operations == ()
    assert result.forget_requests[0].values == ("LOCAL-ONLY",)
    assert result.forget_requests[0].message_ids == (11,)


@pytest.mark.unit
@pytest.mark.no_network
def test_delete_without_a_user_message_is_rejected():
    build, _ = _build()

    result = build.apply(LLMContextUpdate.model_validate({"operations": [
        {"operation": "delete", "section_key": "current_state",
         "target": {"handle": "C1"}, "evidence": [{"handle": "M2"}]},
    ]}))

    _assert_rejected(result, "only a user message can remove Context")


@pytest.mark.unit
@pytest.mark.no_network
def test_earlier_episodes_are_background_that_cannot_be_cited():
    build, _ = _build(earlier_episodes=[_earlier_episode()])
    brief = build.evidence_brief()

    background = brief.split("EARLIER EPISODES")[1]
    assert "Ada chose Postgres for the project last week." in background
    assert "[E1]" not in brief
    update = LLMContextUpdate.model_validate({"operations": [
        {"operation": "add", "section_key": "current_state",
         "markdown": "Uses Postgres.", "evidence": [{"handle": "E1"}]},
    ]})
    assert update.operations == []


@pytest.mark.unit
@pytest.mark.no_network
def test_brief_says_how_full_context_is():
    build, _ = _build(budget_tokens=40_000)

    assert "CONTEXT SIZE: about 4 of 40000 tokens" in build.evidence_brief()


@pytest.mark.unit
@pytest.mark.no_network
def test_separate_forget_requests_keep_their_own_values_and_evidence():
    messages = _messages()
    messages[1] = {**messages[1], 'role': 'user', 'content': 'Forget pottery.'}
    build = ContextUpdateBuild(
        project_id='project-1', domain=_domain(), snapshot=_snapshot(),
        messages=messages, assistant_source_refs=[], budget_tokens=40_000,
    )
    result = build.apply(LLMContextUpdate.model_validate({'forget': [
        {'values': ['local-only'], 'evidence': ['M1']},
        {'values': ['pottery'], 'evidence': ['M2']},
    ]}))
    assert [(r.values, r.message_ids) for r in result.forget_requests] == [
        (('local-only',), (11,)), (('pottery',), (12,)),
    ]


@pytest.mark.unit
@pytest.mark.no_network
def test_sent_times_and_episode_dates_are_on_the_users_clock():
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo

    messages = _messages()
    # 02:30 UTC on May 23 is 22:30 on May 22 in New York.
    messages[0]["timestamp_ms"] = 1684809000000
    source_id = uuid4()
    episode = _earlier_episode().model_copy(update={
        "last_message_at": datetime(2023, 5, 20, 3, 0, tzinfo=timezone.utc),
    })
    build = ContextUpdateBuild(
        project_id="project-1",
        domain=_domain(),
        snapshot=_snapshot(),
        messages=messages,
        assistant_source_refs=_source_refs(source_id),
        earlier_episodes=[episode],
        budget_tokens=40_000,
        zone=ZoneInfo("America/New_York"),
    )
    brief = build.evidence_brief()

    assert "TIMEZONE: sent times and dates are the user's local time (America/New_York)" in brief
    assert "role=user kind=message session=session-1 sent=2023-05-22 22:30:00" in brief
    assert "- 2023-05-19: Ada chose Postgres" in brief
