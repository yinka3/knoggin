"""Scoping, counting and cleanup fixes in the knowledge readers and writers."""

import json
from uuid import uuid4

import pytest

from core.knowledge.db.readers.conflict_discovery_reader import ConflictDiscoveryReader
from core.knowledge.db.readers.entity_reader import EntityReader
from core.knowledge.db.readers.forget_reader import ForgetReader
from core.knowledge.db.readers.message_reader import MessageReader
from core.knowledge.db.writers.graph_writer import GraphWriter
from core.knowledge.db.writers.maintenance_review_writer import MaintenanceReviewWriter
from core.knowledge.db.writers.message_lifecycle_writer import MessageLifecycleWriter
from core.knowledge.maintenance.maintenance_reviews import EntityMergePlan

pytestmark = [
    pytest.mark.storage,
    pytest.mark.requires_postgres,
    pytest.mark.no_network,
]


async def _session(client, session_id, project_id="project-1"):
    await client.execute(
        "INSERT INTO public.sessions (session_id, user_name, project_id) "
        "VALUES (%s, 'ada', %s)",
        (session_id, project_id),
    )


async def _message(client, message_id, session_id, project_id="project-1", content="hello"):
    await client.execute(
        """INSERT INTO public.messages
           (user_name, session_id, message_id, project_id, role, content, timestamp_ms)
           VALUES ('ada', %s, %s, %s, 'user', %s, %s)""",
        (session_id, message_id, project_id, content, message_id * 1000),
    )


async def _entity(client, entity_id, name, *, projects=("project-1",), last_mentioned=None):
    await client.execute(
        "INSERT INTO public.entities (entity_id, user_name, canonical_name) "
        "VALUES (%s, 'ada', %s)",
        (entity_id, name),
    )
    for project_id in projects:
        await client.execute(
            """INSERT INTO public.project_entity_contexts
               (project_id, entity_id, user_name, entity_type, topic, last_mentioned_ms)
               VALUES (%s, %s, 'ada', 'Concept', 'General', %s)""",
            (project_id, entity_id, last_mentioned),
        )


async def _window(client, project_id="project-1"):
    window_id = uuid4()
    await client.execute(
        """INSERT INTO public.project_semantic_windows
           (window_id, user_name, project_id, origin, stage, domain_version,
            policy_snapshot, source_token_count, token_estimator, token_estimator_version,
            completed_at)
           VALUES (%s, 'ada', %s, 'conversation', 'completed', 1,
                   '{}'::jsonb, 0, 'test', 'v1', now())""",
        (window_id, project_id),
    )
    return window_id


async def _relationship(client, window_id, source, target, support_message_ids):
    relationship_id = f"project-1:{source}:{target}:knows"
    await client.execute(
        """INSERT INTO public.relationships
           (relationship_id, user_name, project_id, entity_a_id, entity_b_id,
            relationship_type)
           VALUES (%s, 'ada', 'project-1', %s, %s, 'KNOWS')""",
        (relationship_id, source, target),
    )
    observation = await client.fetch_one(
        """INSERT INTO public.relationship_observations
           (relationship_id, project_id, user_name, semantic_window_id,
            source_entity_id, target_entity_id, observed_relationship_label,
            support_key, observed_at_ms, context)
           VALUES (%s, 'project-1', 'ada', %s, %s, %s, 'KNOWS', %s, 1000, 'note')
           RETURNING observation_id""",
        (relationship_id, window_id, source, target, "a" * 32),
    )
    for message_id in support_message_ids:
        await client.execute(
            """INSERT INTO public.relationship_observation_messages
               (observation_id, project_id, message_id) VALUES (%s, 'project-1', %s)""",
            (observation["observation_id"], message_id),
        )
    return relationship_id


async def test_cleanup_preview_counts_only_this_projects_messages_and_each_row_once(
    real_postgres_client,
):
    pg = real_postgres_client
    await _entity(pg, 2, "Widget", projects=("project-1", "project-2"))
    await _entity(pg, 3, "Gadget")
    await pg.execute("INSERT INTO public.entity_aliases (entity_id, alias) VALUES (2, 'w1'), (2, 'w2')")
    await _session(pg, "s1")
    await _session(pg, "s2", "project-2")
    await _message(pg, 10, "s1")
    await _message(pg, 11, "s1")
    await _message(pg, 20, "s2", "project-2")
    await _message(pg, 21, "s2", "project-2")
    await _message(pg, 22, "s2", "project-2")
    for message_id in (10, 11, 20, 21, 22):
        await pg.execute(
            "INSERT INTO public.message_entity_refs (message_id, entity_id) VALUES (%s, 2)",
            (message_id,),
        )
    window_id = await _window(pg)
    await _relationship(pg, window_id, 2, 3, [10])

    rows = await EntityReader(pg).preview_project_entity_cleanup(
        user_name="ada", project_id="project-1"
    )

    widget = next(row for row in rows if row["entity_id"] == 2)
    assert widget["message_reference_count"] == 2
    assert widget["relationship_count"] == 1
    assert widget["episode_reference_count"] == 0
    assert sorted(widget["aliases"]) == ["w1", "w2"]


async def test_name_search_matches_underscores_literally_and_skips_retired_entities(
    real_postgres_client,
):
    pg = real_postgres_client
    await _entity(pg, 2, "a_b", last_mentioned=5)
    await _entity(pg, 3, "axb", last_mentioned=5)
    await _entity(pg, 4, "a_b retired", last_mentioned=9)
    await pg.execute("UPDATE public.entities SET status = 'retired' WHERE entity_id = 4")
    await _entity(pg, 5, "a_b twin", last_mentioned=5)
    reader = EntityReader(pg)

    found = await reader.search_by_name("a_b", visible_project_ids=["project-1"])

    assert [row["entity_id"] for row in found] == [2, 5]


async def test_related_entities_return_only_the_newest_evidence_refs(real_postgres_client):
    pg = real_postgres_client
    await _entity(pg, 2, "Ada")
    await _entity(pg, 3, "Clinic")
    await _session(pg, "s1")
    for message_id in range(1, 16):
        await _message(pg, message_id, "s1")
    window_id = await _window(pg)
    await _relationship(pg, window_id, 2, 3, list(range(1, 16)))

    [relationship] = await EntityReader(pg).get_related_entities(
        [2], visible_project_ids=["project-1"]
    )

    assert relationship["evidence_message_count"] == 15
    assert [ref["message_id"] for ref in relationship["evidence_refs"]] == list(
        range(15, 5, -1)
    )


async def test_lexical_search_ties_break_by_message_id(real_postgres_client):
    pg = real_postgres_client
    await _session(pg, "s1")
    for message_id in (5, 3, 4):
        await _message(pg, message_id, "s1", content="alpha beta")

    hits = await MessageReader(pg).search_fts(
        "alpha",
        user_name="ada",
        session_ids=["s1"],
        visible_project_ids=["project-1"],
    )

    assert [hit[0] for hit in hits] == [3, 4, 5]


@pytest.mark.parametrize("limit", [0, -1, True, 10_001])
async def test_exchanges_without_embeddings_rejects_a_bad_limit(real_postgres_client, limit):
    with pytest.raises(ValueError, match="limit"):
        await MessageReader(real_postgres_client).get_exchanges_without_embeddings(
            user_name="ada", project_id="project-1", limit=limit
        )


async def test_readers_without_scope_are_rejected_before_querying():
    with pytest.raises(ValueError):
        await ConflictDiscoveryReader(None).get_direct_neighborhood(
            user_name="ada", project_id="", entity_ids=[2]
        )
    with pytest.raises(ValueError):
        await ForgetReader(None).get_due_forget_records(
            user_name="", project_id="project-1", cutoff=None
        )


async def test_reaffirming_a_review_adds_no_event(real_postgres_client):
    pg = real_postgres_client
    writer = MaintenanceReviewWriter(pg)

    async def open_review():
        return await writer.open(
            user_name="ada",
            scope="user-global",
            project_id=None,
            kind="entity_merge",
            reasoning="Same person.",
            proposed_plan=EntityMergePlan(survivor_entity_id=2, retired_entity_id=3),
            dedupe_key="2:3",
        )

    first = await open_review()
    second = await open_review()

    assert first.review_id == second.review_id
    events = await pg.fetch_all("SELECT status FROM public.maintenance_review_events")
    assert [event["status"] for event in events] == ["open"]


async def test_forget_values_that_would_match_everything_are_refused():
    writer = MessageLifecycleWriter(None, object())

    for value in ("", "   ", "ab"):
        with pytest.raises(ValueError, match="at least 3"):
            await writer.forget_messages(
                user_name="ada",
                project_id="project-1",
                values=(value,),
                message_ids=(1,),
                block_ids=(),
            )


async def test_deleting_a_merged_survivor_removes_its_retired_row_and_its_merge_audit(
    real_postgres_client,
):
    pg = real_postgres_client
    await _entity(pg, 2, "Ada")
    await pg.execute(
        "INSERT INTO public.entities (entity_id, user_name, canonical_name, status, redirect_entity_id) "
        "VALUES (3, 'ada', 'Ada L', 'redirected', 2)"
    )
    await _session(pg, "s1")
    await _message(pg, 10, "s1")
    window_id = await _window(pg)
    await pg.execute(
        """INSERT INTO public.message_entity_occurrences
           (window_id, project_id, pass_number, occurrence_index, message_id,
            resolved_entity_id, mention_text)
           VALUES (%s, 'project-1', 1, 0, 10, 3, 'Ada L')""",
        (window_id,),
    )
    await pg.execute(
        """INSERT INTO public.entity_global_merge_audits
           (merge_id, user_name, survivor_entity_id, retired_entity_id, plan,
            affected_project_ids, status)
           VALUES ('merge-1', 'ada', 2, 3, '{"kind": "x"}'::jsonb,
                   '["project-1"]'::jsonb, 'executed')"""
    )
    await pg.execute(
        """INSERT INTO public.entity_global_merge_mutations
           (merge_id, object_kind, object_key, before_value, after_value)
           VALUES ('merge-1', 'entity', '3', '{}'::jsonb, '{}'::jsonb)"""
    )

    deleted = await GraphWriter(pg).delete_selected_project_entities(
        [2], user_name="ada", project_id="project-1"
    )

    assert deleted == [2, 3]
    assert await pg.fetch_all("SELECT entity_id FROM public.entities") == []
    assert await pg.fetch_all("SELECT 1 FROM public.message_entity_occurrences") == []
    audit = await pg.fetch_one(
        "SELECT status, failure_reason, plan FROM public.entity_global_merge_audits"
    )
    assert audit["status"] == "failed"
    assert audit["failure_reason"] == "entity_deleted"
    assert await pg.fetch_all("SELECT 1 FROM public.entity_global_merge_mutations") == []
    assert json.loads(json.dumps(audit["plan"])) == {}
