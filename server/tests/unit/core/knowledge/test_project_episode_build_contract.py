import pytest

from common.schema.episode.generation import (
    LLMEpisodeDecision,
    LLMEpisodeWindowDecision,
)
from common.schema.episode.models import EpisodeNarrativeLimitError
from common.schema.settings import EpisodeSettings
from core.knowledge.episodes.build import ProjectEpisodeBuild
from core.knowledge.episodes.policy import EpisodeGenerationPolicy


def _build(*, settings=None):
    settings = settings or EpisodeSettings()
    return ProjectEpisodeBuild(
        project_id="project-1",
        policy=EpisodeGenerationPolicy.capture(settings=settings),
        messages=[
            {
                "message_id": 10,
                "session_id": "session-a",
                "role": "user",
                "content": "Plan launch",
                "timestamp_ms": 1,
            },
            {
                "message_id": 11,
                "session_id": "session-a",
                "role": "assistant",
                "content": "Drafted plan",
                "timestamp_ms": 2,
                "user_msg_id": 10,
            },
            {
                "message_id": 12,
                "session_id": "session-b",
                "role": "user",
                "content": "Budget approved",
                "timestamp_ms": 3,
            },
        ],
    )


def test_brief_is_readable_and_preserves_source_sessions():
    build = _build()
    build.prepare_local_references()

    brief = build.evidence_brief()

    assert "Session session-a:" in brief
    assert "[message:1] source-position=1 sent=1970-01-01 00:00:00 USER: Plan launch" in brief
    assert "paired-with message:1" in brief
    assert '"message_id"' not in brief
    assert "Prior project episodes" not in brief


def test_brief_marks_clarification_as_an_unresolved_question():
    build = _build()
    build.messages[1]["exchange_outcome"] = "clarification"
    build.prepare_local_references()

    brief = build.evidence_brief()

    assert (
        "[message:2] source-position=2 sent=1970-01-01 00:00:00 "
        "ASSISTANT CLARIFICATION (UNRESOLVED QUESTION): Drafted plan" in brief
    )


def test_overlapping_proposal_is_dropped_and_the_first_is_kept():
    build = _build()
    build.prepare_local_references()
    proposal = LLMEpisodeDecision(
        summary="Launch planning",
        message_influences=["message:1"],
    )

    decisions = build.apply_llm_output(
        LLMEpisodeWindowDecision(proposals=[proposal, proposal])
    )

    assert [decision.message_influences for decision in decisions] == [[10]]
    assert len(build.rejected_proposals) == 1
    assert "cannot share source messages" in build.rejected_proposals[0]


def test_server_rejects_a_narrative_over_the_hard_character_limit():
    build = _build()
    build.prepare_local_references()
    output = LLMEpisodeWindowDecision(
        proposals=[
            LLMEpisodeDecision(
                summary="x" * 4001,
                message_influences=["message:1"],
            )
        ]
    )

    with pytest.raises(EpisodeNarrativeLimitError, match="limit is 4000"):
        build.apply_llm_output(output)


def test_server_rejects_unknown_catalog_message_reference():
    build = _build()
    build.prepare_local_references()
    output = LLMEpisodeWindowDecision(
        proposals=[
            LLMEpisodeDecision(
                summary="Ada described the plan.",
                message_influences=["message:99"],
            )
        ]
    )

    assert build.apply_llm_output(output) == []
    assert "Unknown local ID" in build.rejected_proposals[0]


def test_server_assigns_source_positions_instead_of_using_llm_order():
    build = _build()
    build.prepare_local_references()
    output = LLMEpisodeWindowDecision(
        proposals=[
            LLMEpisodeDecision(
                summary="The plan and approval are one coherent thread.",
                message_influences=["message:3", "message:1"],
            )
        ]
    )

    build.apply_llm_output(output)
    episode = build.create_episodes()[0]

    assert [
        (message.message_id, message.message_position) for message in episode.messages
    ] == [(10, 0), (12, 1)]


def test_over_capacity_multi_exchange_proposal_is_dropped_not_fatal():
    build = _build(settings=EpisodeSettings(max_episode_source_messages=2))
    build.prepare_local_references()

    decisions = build.apply_llm_output(
        LLMEpisodeWindowDecision(
            proposals=[
                LLMEpisodeDecision(
                    summary="Three messages across two exchanges do not fit.",
                    message_influences=["message:1", "message:2", "message:3"],
                ),
                LLMEpisodeDecision(
                    summary="The launch plan alone fits.",
                    message_influences=["message:1", "message:2"],
                ),
            ]
        )
    )

    assert [decision.message_influences for decision in decisions] == [[10, 11]]
    assert "source message limit" in build.rejected_proposals[0]


def test_one_oversized_exchange_is_always_a_valid_episode():
    build = _build(settings=EpisodeSettings(max_episode_source_tokens=1))
    build.prepare_local_references()

    decisions = build.apply_llm_output(
        LLMEpisodeWindowDecision(
            proposals=[
                LLMEpisodeDecision(
                    summary="One exchange cannot be split further.",
                    message_influences=["message:1", "message:2"],
                ),
                LLMEpisodeDecision(
                    summary="Two exchanges over the token budget.",
                    message_influences=["message:3", "message:1"],
                ),
            ]
        )
    )

    assert [decision.message_influences for decision in decisions] == [[10, 11]]
    assert len(build.rejected_proposals) == 1


def test_window_creates_multiple_distinct_immutable_episodes():
    build = _build()
    build.prepare_local_references()
    output = LLMEpisodeWindowDecision(
        proposals=[
            LLMEpisodeDecision(
                summary="The team planned the launch.",
                message_influences=["message:1", "message:2"],
            ),
            LLMEpisodeDecision(
                summary="The budget received approval.",
                message_influences=["message:3"],
            ),
        ]
    )

    build.apply_llm_output(output)
    episodes = build.create_episodes()

    assert len(episodes) == 2
    assert len({episode.episode_id for episode in episodes}) == 2
    assert [message.message_id for message in episodes[0].messages] == [10, 11]
    assert [message.message_id for message in episodes[1].messages] == [12]
    assert all("decision_action" not in episode.generator_metadata for episode in episodes)
    assert all("episode_policy" in episode.generator_metadata for episode in episodes)


def test_empty_window_output_creates_no_episodes():
    build = _build()
    build.prepare_local_references()

    assert build.apply_llm_output(LLMEpisodeWindowDecision(proposals=[])) == []
    assert build.create_episodes() == []


def test_evidence_brief_shows_when_each_message_was_sent():
    build = ProjectEpisodeBuild(
        project_id="project-1",
        policy=EpisodeGenerationPolicy.capture(settings=EpisodeSettings()),
        messages=[
            {"message_id": 1, "session_id": "s", "role": "user", "content": "Hi",
             "timestamp_ms": 1684757400000},
        ],
    )
    build.prepare_local_references()

    assert "sent=2023-05-22 12:10:00 USER: Hi" in build.evidence_brief()


def test_every_distinct_topic_in_a_window_can_get_its_own_episode():
    # A cap here silently left two-thirds of a 10-conversation window with no
    # Episode. Only source overlap and per-Episode limits bound the count.
    messages = [
        {"message_id": 100 + index, "session_id": "s", "role": "user",
         "content": f"Topic {index}.", "timestamp_ms": 1000 + index}
        for index in range(1, 41)
    ]
    build = ProjectEpisodeBuild(
        project_id="project-1",
        policy=EpisodeGenerationPolicy.capture(settings=EpisodeSettings()),
        messages=messages,
    )
    build.prepare_local_references()
    proposals = [
        LLMEpisodeDecision(summary=f"Topic {index}.", message_influences=[f"message:{index}"])
        for index in range(1, 41)
    ]

    decisions = build.apply_llm_output(LLMEpisodeWindowDecision(proposals=proposals))

    assert len(decisions) == 40
    assert build.rejected_proposals == []


def _event(**overrides):
    event = {
        "what": "Ada took a day hike at Muir Woods with family",
        "kind": "trip",
        "start_date": "2023-03-10",
        "precision": "day",
        "date_text": "just got back",
        "sources": ["message:1"],
    }
    event.update(overrides)
    return event


def _apply_events(*events, influences=("message:1", "message:2")):
    build = _build()
    build.prepare_local_references()
    build.apply_llm_output(
        LLMEpisodeWindowDecision(
            proposals=[
                LLMEpisodeDecision(
                    summary="Ada asked about backpacks.",
                    message_influences=list(influences),
                    events=list(events),
                )
            ]
        )
    )
    return build


def test_episode_keeps_events_from_its_own_messages_with_resolved_sources():
    build = _apply_events(_event())

    episode = build.create_episodes()[0]

    assert len(episode.events) == 1
    event = episode.events[0]
    assert event.what == "Ada took a day hike at Muir Woods with family"
    assert event.kind == "trip"
    assert str(event.start_date) == "2023-03-10" and str(event.end_date) == "2023-03-10"
    assert event.source_message_ids == [10]


def test_event_citing_a_message_outside_its_episode_is_dropped_not_the_episode():
    build = _apply_events(_event(), _event(what="Budget approved", sources=["message:3"]))

    episode = build.create_episodes()[0]

    assert [event.what for event in episode.events] == [
        "Ada took a day hike at Muir Woods with family"
    ]
    assert any("event" in reason for reason in build.rejected_proposals)


def test_vague_dates_stay_a_range_and_unknown_kinds_become_other():
    build = _apply_events(
        _event(
            kind="volunteered",
            start_date="2023-02-01",
            end_date="2023-02-28",
            precision="month",
            date_text="back in February",
        )
    )

    event = build.create_episodes()[0].events[0]

    assert event.kind == "other"
    assert (str(event.start_date), str(event.end_date)) == ("2023-02-01", "2023-02-28")
    assert event.precision == "month" and event.date_text == "back in February"


def test_event_with_an_unreadable_date_keeps_no_date():
    build = _apply_events(_event(start_date="sometime", precision="approximate"))

    event = build.create_episodes()[0].events[0]

    assert event.start_date is None and event.end_date is None
    assert event.precision == "unknown"


def test_malformed_event_is_dropped_without_losing_the_episode():
    build = _apply_events({"kind": "trip", "sources": ["message:1"]})

    episodes = build.create_episodes()

    assert len(episodes) == 1 and episodes[0].events == []


def test_evidence_brief_shows_sent_times_on_the_users_clock():
    from zoneinfo import ZoneInfo

    # 02:30 UTC on May 23 is 22:30 on May 22 in New York: "today" is the 22nd.
    build = ProjectEpisodeBuild(
        project_id="project-1",
        policy=EpisodeGenerationPolicy.capture(settings=EpisodeSettings()),
        messages=[
            {"message_id": 1, "session_id": "s", "role": "user",
             "content": "I went today", "timestamp_ms": 1684809000000},
        ],
        zone=ZoneInfo("America/New_York"),
    )
    build.prepare_local_references()
    brief = build.evidence_brief()

    assert "sent=2023-05-22 22:30:00 USER: I went today" in brief
    assert "Sent times are the user's local time (America/New_York)." in brief
