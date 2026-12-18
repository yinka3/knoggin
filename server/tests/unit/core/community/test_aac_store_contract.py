from __future__ import annotations

from typing import Any

import pytest

from core.community.aac_store import AACStore


class RecordingPostgres:
    def __init__(self, *, rows: list[list[dict[str, Any]]] | None = None) -> None:
        self.write_calls: list[tuple[str, dict[str, Any]]] = []
        self.read_calls: list[tuple[str, dict[str, Any]]] = []
        self.rows = list(rows or [])

    async def execute(self, query: str, params: dict[str, Any]) -> int:
        self.write_calls.append((query, params))
        return 1

    async def fetch_all(
        self,
        query: str,
        params: dict[str, Any],
    ) -> list[dict[str, Any]]:
        self.read_calls.append((query, params))
        return self.rows.pop(0) if self.rows else []


@pytest.mark.storage
@pytest.mark.no_network
async def test_aac_store_persists_user_level_discussion_and_timeline():
    postgres = RecordingPostgres()
    store = AACStore(postgres)

    await store.create_discussion(
        discussion_id="discussion-1",
        user_name="ada",
        topic="Review contradictory evidence",
        token_budget=50_000,
    )
    timeline_id = await store.append_timeline(
        discussion_id="discussion-1",
        user_name="ada",
        kind="agent_message",
        agent_id="agent-1",
        content="The source dates conflict.",
    )
    await store.finish_discussion(
        discussion_id="discussion-1",
        user_name="ada",
        status="completed",
        end_reason="token_budget",
        tokens_used=51_200,
    )

    assert timeline_id
    create_query, create_params = postgres.write_calls[0]
    assert "INSERT INTO public.aac_discussions" in create_query
    assert create_params == {
        "discussion_id": "discussion-1",
        "user_name": "ada",
        "topic": "Review contradictory evidence",
        "token_budget": 50_000,
    }
    timeline_query, timeline_params = postgres.write_calls[1]
    assert "INSERT INTO public.aac_timeline" in timeline_query
    assert "FROM public.aac_discussions" in timeline_query
    assert timeline_params["agent_id"] == "agent-1"
    finish_query, finish_params = postgres.write_calls[2]
    assert "status = 'active'" in finish_query
    assert "end_reason = %(end_reason)s" in finish_query
    assert finish_params["end_reason"] == "token_budget"
    assert finish_params["tokens_used"] == 51_200


@pytest.mark.storage
@pytest.mark.no_network
async def test_aac_store_keeps_insights_independent_and_scopes_agent_reads():
    postgres = RecordingPostgres(
        rows=[
            [
                {
                    "insight_id": "insight-1",
                    "author_agent_id": "agent-1",
                    "visibility": "shared",
                    "content": "Prefer contemporaneous evidence.",
                }
            ]
        ]
    )
    store = AACStore(postgres)

    insight_id = await store.create_insight(
        user_name="ada",
        discussion_id="discussion-1",
        author_agent_id="agent-1",
        visibility="shared",
        content="Prefer contemporaneous evidence.",
    )
    rows = await store.search_insights(
        user_name="ada",
        viewer_agent_id="agent-2",
        query="evidence",
    )

    insight_query, insight_params = postgres.write_calls[0]
    assert "INSERT INTO public.aac_insights" in insight_query
    assert "WHERE %(discussion_id)s::text IS NULL OR EXISTS" in insight_query
    assert insight_params["insight_id"] == insight_id
    read_query, read_params = postgres.read_calls[0]
    assert "visibility = 'shared' OR author_agent_id = %(viewer_agent_id)s" in read_query
    assert read_params == {
        "user_name": "ada",
        "viewer_agent_id": "agent-2",
        "query": "evidence",
        "pattern": "evidence",
        "limit": 20,
    }
    assert rows[0]["insight_id"] == "insight-1"


@pytest.mark.storage
@pytest.mark.no_network
async def test_aac_insight_without_discussion_uses_typed_null_predicate():
    postgres = RecordingPostgres()
    store = AACStore(postgres)

    await store.create_insight(
        user_name="ada", author_agent_id="agent-1", content="Independent insight.",
    )

    query, params = postgres.write_calls[0]
    assert "WHERE %(discussion_id)s::text IS NULL OR EXISTS" in query
    assert params["discussion_id"] is None


@pytest.mark.storage
@pytest.mark.no_network
async def test_aac_store_exposes_history_and_all_insights_to_the_owning_user():
    postgres = RecordingPostgres(
        rows=[
            [{"discussion_id": "discussion-1", "status": "completed"}],
            [{"timeline_id": "timeline-1", "kind": "agent_message"}],
            [{"insight_id": "private-1", "visibility": "private"}],
            [{"voter_agent_id": "agent-2", "vote": "up"}],
        ]
    )
    store = AACStore(postgres)

    discussions = await store.list_discussions(user_name="ada")
    timeline = await store.list_timeline(
        discussion_id="discussion-1",
        user_name="ada",
    )
    insights = await store.list_user_insights(user_name="ada", query="evidence")
    votes = await store.list_insight_votes(
        insight_id="private-1",
        user_name="ada",
    )

    discussion_query, discussion_params = postgres.read_calls[0]
    assert "FROM public.aac_discussions" in discussion_query
    assert discussion_params == {"user_name": "ada", "limit": 20}
    timeline_query, timeline_params = postgres.read_calls[1]
    assert "JOIN public.aac_discussions AS discussion" in timeline_query
    assert timeline_params == {
        "discussion_id": "discussion-1",
        "user_name": "ada",
        "limit": 100,
        "after_sequence": 0,
    }
    insight_query, insight_params = postgres.read_calls[2]
    assert "visibility = 'shared'" not in insight_query
    assert insight_params == {
        "user_name": "ada", "query": "evidence", "pattern": "evidence", "limit": 20,
    }
    assert discussions[0]["discussion_id"] == "discussion-1"
    assert timeline[0]["timeline_id"] == "timeline-1"
    assert insights[0]["visibility"] == "private"
    assert votes[0]["voter_agent_id"] == "agent-2"


async def test_timeline_cursor_is_scoped_and_uses_sequence_order():
    postgres = RecordingPostgres()
    await AACStore(postgres).list_timeline(discussion_id="d", user_name="ada", limit=2, after_sequence=17)
    query, params = postgres.read_calls[0]
    assert "timeline.event_sequence > %(after_sequence)s" in query
    assert "ORDER BY timeline.event_sequence" in query
    assert "discussion.user_name = %(user_name)s" in query
    assert params["after_sequence"] == 17


@pytest.mark.parametrize("cursor", [-1, True, "1", 1.5])
async def test_timeline_rejects_invalid_cursor_before_database_read(cursor):
    postgres = RecordingPostgres()
    with pytest.raises(ValueError, match="cursor"):
        await AACStore(postgres).list_timeline(discussion_id="d", user_name="ada", after_sequence=cursor)
    assert not postgres.read_calls


@pytest.mark.storage
@pytest.mark.no_network
async def test_aac_store_allows_only_other_agents_to_vote_on_shared_insights():
    postgres = RecordingPostgres()
    store = AACStore(postgres)

    await store.cast_insight_vote(
        insight_id="insight-1",
        user_name="ada",
        voter_agent_id="agent-2",
        vote="up",
        reason="It reflects the cited material.",
    )
    removed = await store.remove_insight_vote(
        insight_id="insight-1",
        user_name="ada",
        voter_agent_id="agent-2",
    )

    vote_query, vote_params = postgres.write_calls[0]
    assert "author_agent_id <> %(voter_agent_id)s" in vote_query
    assert "ON CONFLICT (insight_id, voter_agent_id) DO UPDATE" in vote_query
    assert vote_params["reason"] == "It reflects the cited material."
    assert "DELETE FROM public.aac_insight_votes" in postgres.write_calls[1][0]
    assert removed is True


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("operation", "kwargs", "message"),
    [
        (
            "append_timeline",
            {
                "discussion_id": "discussion-1",
                "user_name": "ada",
                "kind": "unknown",
                "content": "Nope",
            },
            "timeline kind",
        ),
        (
            "finish_discussion",
            {
                "discussion_id": "discussion-1",
                "user_name": "ada",
                "status": "completed",
                "end_reason": "unknown",
                "tokens_used": 0,
            },
            "end reason",
        ),
        (
            "create_insight",
            {
                "user_name": "ada",
                "author_agent_id": "agent-1",
                "visibility": "hidden",
                "content": "Nope",
            },
            "visibility",
        ),
        (
            "cast_insight_vote",
            {
                "insight_id": "insight-1",
                "user_name": "ada",
                "voter_agent_id": "agent-2",
                "vote": "maybe",
                "reason": "Nope",
            },
            "vote",
        ),
    ],
)
async def test_aac_store_rejects_invalid_domain_state_before_database_access(
    operation,
    kwargs,
    message,
):
    postgres = RecordingPostgres()
    store = AACStore(postgres)

    with pytest.raises(ValueError, match=message):
        await getattr(store, operation)(**kwargs)

    assert postgres.write_calls == []
