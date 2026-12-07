"""A forgotten message's words leave every reader at once, and every column at erasure."""

import json
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from core.knowledge.db.readers.entity_reader import EntityReader
from core.knowledge.db.readers.message_reader import MessageReader
from core.knowledge.db.readers.semantic_window_reader import SemanticWindowReader
from core.knowledge.db.writers.forget_writer import ForgetWriter
from core.knowledge.db.writers.message_lifecycle_writer import MessageLifecycleWriter

SECRET = "my diagnosis is lupus"
STEER = "mention the lupus result"


async def _seed(client):
    """Chat with a secret exchange (1, 2), a normal exchange (3, 4) whose run
    got the steer message 5, and a relationship supported by both exchanges."""

    window_id = uuid4()
    await client.execute(
        "INSERT INTO public.sessions (session_id, project_id, user_name) "
        "VALUES ('chat-1', 'project-1', 'ada')"
    )
    steer = {"steer_id": "steer-1", "instruction": STEER, "state": "applied",
             "response_annotations": [{"message_id": 2, "start": 0, "end": 5,
                                       "quote": "lupus"}]}
    for message_id, role, content, user_msg_id, metadata in (
        (1, "user", f"Note: {SECRET}.", None, {}),
        (2, "assistant", "Noted the lupus diagnosis.", 1, {}),
        (3, "user", "What is on my calendar?", None, {"run_steer": steer}),
        (4, "assistant", "A dentist visit.", 3, {}),
        (5, "user", STEER, None, {"origin": "steer", "run_steer": steer}),
    ):
        closed = role == "user"
        await client.execute(
            """INSERT INTO public.messages
               (user_name, session_id, project_id, message_id, role, content,
                user_msg_id, metadata, timestamp_ms, exchange_state,
                exchange_outcome, exchange_closed_at_ms)
               VALUES ('ada', 'chat-1', 'project-1', %s, %s, %s, %s, %s::jsonb, %s,
                       %s, %s, %s)""",
            (message_id, role, content, user_msg_id, json.dumps(metadata),
             message_id * 1000, "closed" if closed else "open",
             ("assistant_final" if message_id != 5 else "user_only") if closed else None,
             message_id * 1000 if closed else None),
        )
    await client.execute(
        """INSERT INTO public.project_semantic_windows
           (window_id, user_name, project_id, origin, stage, domain_version,
            policy_snapshot, source_token_count, token_estimator, token_estimator_version,
            completed_at)
           VALUES (%s, 'ada', 'project-1', 'conversation', 'completed', 1,
                   '{}'::jsonb, 0, 'test', 'v1', now())""",
        (window_id,),
    )
    for key, cited in (("0:1", [1]), ("1:3", [3])):
        await client.execute(
            """INSERT INTO public.project_jev_identity_decisions
               (window_id, project_id, pass_number, occurrence_key, decision,
                eligible_candidate_count, offered_candidate_count,
                candidate_set_truncated)
               VALUES (%s, 'project-1', 1, %s, %s::jsonb, 1, 1, false)""",
            (window_id, key, json.dumps({
                "mention_text": "lupus" if cited == [1] else "dentist",
                "record": {"evidence_message_ids": cited},
            })),
        )
    await client.execute(
        """INSERT INTO public.entities (entity_id, user_name, canonical_name)
           VALUES (2, 'ada', 'Ada'), (4, 'ada', 'Clinic')"""
    )
    await client.execute(
        """INSERT INTO public.project_entity_contexts
           (project_id, entity_id, user_name, entity_type, topic)
           VALUES ('project-1', 2, 'ada', 'Person', 'General'),
                  ('project-1', 4, 'ada', 'Place', 'General')"""
    )
    await client.execute(
        """INSERT INTO public.relationships
           (relationship_id, user_name, project_id, entity_a_id, entity_b_id,
            relationship_type)
           VALUES ('project-1:2:4:visits', 'ada', 'project-1', 2, 4, 'VISITS')"""
    )
    observation = await client.fetch_one(
        """INSERT INTO public.relationship_observations
           (relationship_id, project_id, user_name, semantic_window_id,
            source_entity_id, target_entity_id, observed_relationship_label,
            support_key, observed_at_ms)
           VALUES ('project-1:2:4:visits', 'project-1', 'ada', %s,
                   2, 4, 'VISITS', %s, 1000)
           RETURNING observation_id""",
        (window_id, "f" * 32),
    )
    for message_id in (1, 3):
        await client.execute(
            """INSERT INTO public.relationship_observation_messages
               (observation_id, project_id, message_id) VALUES (%s, 'project-1', %s)""",
            (observation["observation_id"], message_id),
        )


async def _forget(client, *message_ids):
    return await MessageLifecycleWriter(client, None).forget_messages(
        user_name="ada", project_id="project-1", values=(),
        message_ids=message_ids, block_ids=(),
    )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_forgotten_messages_leave_every_reader_before_erasure(real_postgres_client):
    client = real_postgres_client
    await _seed(client)

    assert sorted(await _forget(client, 1, 5)) == [1, 2, 5]

    messages = MessageReader(client)
    found = await messages.get_messages_by_ids(
        [1, 2, 3, 4, 5], user_name="ada", session_ids=["chat-1"],
        visible_project_ids=["project-1"],
    )
    assert [row["id"] for row in found] == [3, 4]

    history = await messages.get_session_history(
        user_name="ada", session_id="chat-1", limit=50,
    )
    assert [row["message_id"] for row in history] == [3, 4]
    # The steer was forgotten, so its words leave the turn it changed too.
    assert history[0]["metadata"]["run_steer"] == {"steer_id": "steer-1", "state": "applied"}
    assert all(SECRET not in json.dumps(row, default=str) for row in history)
    assert all(STEER not in json.dumps(row, default=str) for row in history)

    pending = await messages.get_exchanges_without_embeddings(
        user_name="ada", project_id="project-1", limit=50,
    )
    assert [row["user_message_id"] for row in pending] == [3]

    [relationship] = await EntityReader(client).get_related_entities(
        [2], visible_project_ids=["project-1"],
    )
    assert [ref["message_id"] for ref in relationship["evidence_refs"]] == [3]

    remaining = await client.fetch_all(
        "SELECT occurrence_key FROM public.project_jev_identity_decisions"
    )
    assert [row["occurrence_key"] for row in remaining] == ["1:3"]
    windows = SemanticWindowReader(client)
    assert await windows.list_jev_decisions_for_message(
        1, user_name="ada", project_id="project-1",
    ) is None
    kept = await windows.list_jev_decisions_for_message(
        3, user_name="ada", project_id="project-1",
    )
    assert len(kept["decisions"]) == 1


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_erasure_removes_forgotten_text_from_message_metadata(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    await _forget(client, 5)
    record = await client.fetch_one(
        "SELECT forget_id FROM public.project_forget_records WHERE project_id = 'project-1'"
    )
    await client.execute(
        "UPDATE public.project_forget_records SET cleanup_completed_at = now() "
        "WHERE forget_id = %s", (record["forget_id"],),
    )

    assert await ForgetWriter(client).erase_forget_record(
        record["forget_id"], user_name="ada", project_id="project-1",
        cutoff=datetime.now(timezone.utc) + timedelta(seconds=1),
    )

    row = await client.fetch_one(
        "SELECT content, metadata FROM public.messages WHERE message_id = 5"
    )
    assert row["content"] == ""
    assert row["metadata"] == {
        "origin": "steer", "run_steer": {"steer_id": "steer-1", "state": "applied"},
    }
