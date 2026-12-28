"""A forgotten message's words leave every reader at once, and every column at erasure."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from core.knowledge.db.readers.entity_reader import EntityReader
from core.knowledge.db.readers.forgotten_notes import NOTE_WITHHELD
from core.knowledge.db.readers.message_reader import MessageReader
from core.knowledge.db.readers.relationship_observation_reader import (
    RelationshipObservationReader,
)
from core.knowledge.db.readers.semantic_window_reader import SemanticWindowReader
from core.knowledge.db.writers.forget_writer import ForgetWriter
from core.knowledge.db.writers.graph_writer import GraphWriter
from core.knowledge.db.writers.message_lifecycle_writer import MessageLifecycleWriter
from core.knowledge.store import KnowledgeStore

SECRET = "my diagnosis is lupus"
STEER = "mention the lupus result"
NOTE = "Ada sees the clinic about lupus."
MIGRATION = (
    Path(__file__).parents[3] / "src" / "infrastructure" / "migrations"
    / "0024_quotes_out_of_message_text.sql"
)
QUOTE = {"message_id": 2, "start": 0, "end": 5, "quote": "lupus"}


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
        (3, "user", "What is on my calendar?", None,
         {"run_steer": steer, "response_annotations": [QUOTE]}),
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
            support_key, observed_at_ms, context)
           VALUES ('project-1:2:4:visits', 'project-1', 'ada', %s,
                   2, 4, 'VISITS', %s, 1000, %s)
           RETURNING observation_id""",
        (window_id, "f" * 32, NOTE),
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
    # Message 3 keeps its own words; the answer it quoted is shown as forgotten.
    assert history[0]["content"] == "What is on my calendar?"
    assert history[0]["forgotten_quote_ids"] == [2]

    pending = await messages.get_exchanges_without_embeddings(
        user_name="ada", project_id="project-1", limit=50,
    )
    assert [row["user_message_id"] for row in pending] == [3]

    [relationship] = await EntityReader(client).get_related_entities(
        [2], visible_project_ids=["project-1"],
    )
    assert [ref["message_id"] for ref in relationship["evidence_refs"]] == [3]
    # Its note may quote the forgotten message, so it is withheld until rewritten.
    assert [ref["context"] for ref in relationship["observation_refs"]] == [NOTE_WITHHELD]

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


async def _complete_cleanup(client):
    await MessageLifecycleWriter(client, None).complete_forget_cleanup(
        user_name="ada", project_id="project-1",
    )
    row = await client.fetch_one(
        "SELECT cleanup_completed_at FROM public.project_forget_records"
    )
    return row["cleanup_completed_at"] is not None


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_note_is_written_again_before_erasure_may_start(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    await _forget(client, 1)

    [row] = await RelationshipObservationReader(client).get_notes_with_forgotten_support(
        user_name="ada", project_id="project-1",
    )
    assert row["context"] == NOTE and row["forgotten_ids"] == [1]
    assert [message["message_id"] for message in row["messages"]] == [3]
    assert not await _complete_cleanup(client)  # the note still draws on message 1

    writer = GraphWriter(client)
    write = dict(user_name="ada", project_id="project-1",
                 observation_id=row["observation_id"], supported=True,
                 note="Ada goes to the clinic.", forgotten_message_ids=[1])
    assert not await writer.rewrite_relationship_note(expected_context="stale", **write)
    assert await writer.rewrite_relationship_note(expected_context=NOTE, **write)

    [relationship] = await EntityReader(client).get_related_entities(
        [2], visible_project_ids=["project-1"],
    )
    assert [ref["context"] for ref in relationship["observation_refs"]] == [
        "Ada goes to the clinic."
    ]
    links = await client.fetch_all(
        "SELECT message_id FROM public.relationship_observation_messages"
    )
    assert [link["message_id"] for link in links] == [3]
    assert await _complete_cleanup(client)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_relationship_the_remaining_messages_do_not_show_goes(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    await _forget(client, 1)
    [row] = await RelationshipObservationReader(client).get_notes_with_forgotten_support(
        user_name="ada", project_id="project-1",
    )

    assert await GraphWriter(client).rewrite_relationship_note(
        user_name="ada", project_id="project-1", observation_id=row["observation_id"],
        expected_context=NOTE, note=None, supported=False, forgotten_message_ids=[1],
    )

    assert await client.fetch_all("SELECT 1 FROM public.relationship_observations") == []
    assert await client.fetch_all("SELECT 1 FROM public.relationships") == []
    assert await _complete_cleanup(client)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_erasure_empties_quotes_of_an_erased_answer(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    await _forget(client, 1)
    await client.execute("UPDATE public.project_forget_records SET cleanup_completed_at = now()")
    record = await client.fetch_one("SELECT forget_id FROM public.project_forget_records")

    assert await ForgetWriter(client).erase_forget_record(
        record["forget_id"], user_name="ada", project_id="project-1",
        cutoff=datetime.now(timezone.utc) + timedelta(seconds=1),
    )

    row = await client.fetch_one("SELECT content, metadata FROM public.messages WHERE message_id = 3")
    assert row["content"] == "What is on my calendar?"
    assert row["metadata"]["response_annotations"] == [{**QUOTE, "quote": ""}]
    assert row["metadata"]["run_steer"]["response_annotations"] == [{**QUOTE, "quote": ""}]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_migration_moves_quotes_out_of_stored_message_text(real_postgres_client):
    client = real_postgres_client
    await client.execute(
        "INSERT INTO public.sessions (session_id, project_id, user_name) "
        "VALUES ('chat-1', 'project-1', 'ada')"
    )
    appended = "\n\n**Response excerpts I am referring to:**\nAssistant message 2, selected text: lupus"
    for message_id, content in ((6, "Fix this" + appended), (7, "Typed by hand" + "\n\nmore")):
        await client.execute(
            """INSERT INTO public.messages
               (user_name, session_id, project_id, message_id, role, content, metadata,
                timestamp_ms, exchange_state, exchange_outcome, exchange_closed_at_ms)
               VALUES ('ada', 'chat-1', 'project-1', %s, 'user', %s, %s::jsonb, 1,
                       'closed', 'user_only', 1)""",
            (message_id, content, json.dumps({"response_annotations": [QUOTE]})),
        )

    await client.execute(MIGRATION.read_text(encoding="utf-8"))

    rows = await client.fetch_all(
        "SELECT message_id, content FROM public.messages ORDER BY message_id"
    )
    assert [(row["message_id"], row["content"]) for row in rows] == [
        (6, "Fix this"), (7, "Typed by hand\n\nmore"),
    ]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_jev_verdict_is_kept_without_message_text(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    await _forget(client, 1)
    [row] = await RelationshipObservationReader(client).get_notes_with_forgotten_support(
        user_name="ada", project_id="project-1",
    )
    verdict = {"jev_choice": "shown", "jev_confidence": 0.93,
               "jev_probabilities": {"shown": 0.9, "not_shown": 0.05,
                                     "insufficient_evidence": 0.05},
               "kept": True}

    assert await GraphWriter(client).rewrite_relationship_note(
        user_name="ada", project_id="project-1", observation_id=row["observation_id"],
        expected_context=NOTE, note=None, supported=True, forgotten_message_ids=[1],
        jev_decision=verdict,
    )

    [stored] = await client.fetch_all(
        "SELECT * FROM public.project_jev_relationship_support_decisions"
    )
    assert (stored["observation_id"], stored["relationship_id"]) == (
        row["observation_id"], "project-1:2:4:visits",
    )
    assert (stored["model_supported"], stored["jev_choice"], stored["kept"]) == (
        False, "shown", True,
    )
    assert "lupus" not in json.dumps(stored, default=str)
    # Kept, so the relationship stays with its remaining evidence.
    [relationship] = await EntityReader(client).get_related_entities(
        [2], visible_project_ids=["project-1"],
    )
    assert [ref["message_id"] for ref in relationship["evidence_refs"]] == [3]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_an_episode_built_after_the_forget_is_still_rewritten(real_postgres_client):
    from core.knowledge.db.readers.episode_reader import EpisodeReader

    client = real_postgres_client
    await _seed(client)
    # Both hold message 1. "late" was built after the forget, as when its
    # window ran later or the server's clock is ahead of the database's;
    # "cleaned" was rewritten after it.
    await client.execute(
        """INSERT INTO public.episodes
               (episode_id, project_id, summary, source_message_count,
                created_at, updated_at, generator_metadata)
           VALUES ('late', 'project-1', %s, 1, now() + interval '1 hour', now(), '{}'),
                  ('cleaned', 'project-1', 'Ada noted a diagnosis.', 1,
                   now() - interval '1 hour', now(), '{}')""",
        (f"Ada said: {SECRET}",),
    )
    for episode_id in ("late", "cleaned"):
        await client.execute(
            """INSERT INTO public.episode_messages
                   (episode_id, project_id, session_id, message_id, message_position)
               VALUES (%s, 'project-1', 'chat-1', 1, 0)""",
            (episode_id,),
        )
    await _forget(client, 1)
    await client.execute(
        """UPDATE public.episodes SET generator_metadata = jsonb_build_object(
               'forgotten_rewritten_at', clock_timestamp() + interval '1 second')
           WHERE episode_id = 'cleaned'"""
    )

    rows = await EpisodeReader(client).get_episodes_with_forgotten_sources(
        user_name="ada", project_id="project-1"
    )

    assert [row["episode_id"] for row in rows] == ["late"]
    assert rows[0]["forgotten_ids"] == [1]


async def _episode_holding(client, episode_id, *message_ids, metadata="{}"):
    await client.execute(
        """INSERT INTO public.episodes
               (episode_id, project_id, summary, source_message_count,
                created_at, updated_at, generator_metadata)
           VALUES (%s, 'project-1', %s, %s, now() - interval '1 hour', now(), %s::jsonb)""",
        (episode_id, f"Ada said: {SECRET}", len(message_ids), metadata),
    )
    for position, message_id in enumerate(message_ids):
        await client.execute(
            """INSERT INTO public.episode_messages
                   (episode_id, project_id, session_id, message_id, message_position)
               VALUES (%s, 'project-1', 'chat-1', %s, %s)""",
            (episode_id, message_id, position),
        )


async def _rewrite(client, row):
    from core.knowledge.db.writers.episode_writer import EpisodeWriter

    return await EpisodeWriter(client).forget_in_episode(
        episode_id=row["episode_id"], user_name="ada", project_id="project-1",
        summary="Ada noted something.", new_developments=[], updates=[], unresolved=[],
        embedding=[0.1] * 768, forgotten_message_ids=list(row["forgotten_ids"]),
        expected_updated_at=row["updated_at"],
    )


async def _forgotten_episodes(client):
    from core.knowledge.db.readers.episode_reader import EpisodeReader

    return await EpisodeReader(client).get_episodes_with_forgotten_sources(
        user_name="ada", project_id="project-1"
    )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_message_forgotten_while_a_rewrite_waits_is_rewritten_next(
    real_postgres_client,
):
    client = real_postgres_client
    await _seed(client)
    await _episode_holding(client, "ep", 1, 3)
    await _forget(client, 1)
    [read] = await _forgotten_episodes(client)
    assert read["forgotten_ids"] == [1]

    # Message 3 is forgotten while the rewrite for message 1 waits on the
    # model, so the rewrite stored after it still holds message 3's words.
    await _forget(client, 3)
    assert await _rewrite(client, read) is True

    [again] = await _forgotten_episodes(client)
    assert again["episode_id"] == "ep"
    assert again["forgotten_ids"] == [3]
    assert await _rewrite(client, again) is True
    assert await _forgotten_episodes(client) == []


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_an_episode_rewritten_before_the_list_keeps_what_its_time_covered(
    real_postgres_client,
):
    client = real_postgres_client
    await _seed(client)
    await _forget(client, 1)
    # Rewritten for message 1 by an older version, which stored only a time.
    await _episode_holding(
        client, "old", 1, 3,
        metadata=json.dumps({"forgotten_rewritten_at": (
            datetime.now(timezone.utc) + timedelta(seconds=1)
        ).isoformat()}),
    )
    assert await _forgotten_episodes(client) == []
    await _forget(client, 3)
    # Forgotten after that time, as a later forget is.
    await client.execute(
        """UPDATE public.messages SET forgotten_at = clock_timestamp() + interval '1 minute'
           WHERE message_id = 3"""
    )

    [read] = await _forgotten_episodes(client)
    assert read["forgotten_ids"] == [3]
    assert await _rewrite(client, read) is True

    metadata = await client.fetch_one(
        "SELECT generator_metadata FROM public.episodes WHERE episode_id = 'old'"
    )
    assert metadata["generator_metadata"]["forgotten_rewritten_ids"] == [1, 3]
    assert await _forgotten_episodes(client) == []


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_erasure_removes_every_run_capture_that_could_have_read_the_messages(
    real_postgres_client,
):
    client = real_postgres_client
    await _seed(client)
    await client.execute(
        "INSERT INTO public.sessions (session_id, project_id, user_name) "
        "VALUES ('chat-2', 'project-2', 'ada')"
    )
    for run_id, project_id, session_id, readable, started in (
        ("before", "project-1", "chat-1", ["project-1"], "now() - interval '1 hour'"),
        # Another project's run that could search this one.
        ("reader", "project-2", "chat-2", ["project-1", "project-2"], "now() - interval '1 hour'"),
        # Started after cleanup: its tools could no longer see the text.
        ("after", "project-1", "chat-1", ["project-1"], "now() + interval '1 hour'"),
        ("unrelated", "project-2", "chat-2", ["project-2"], "now() - interval '1 hour'"),
    ):
        await client.execute(
            f"""INSERT INTO public.agent_run_captures
                   (run_id, user_name, project_id, session_id, readable_project_ids,
                    started_at, inputs)
               VALUES (%s, 'ada', %s, %s, %s, {started}, %s::jsonb)""",
            (run_id, project_id, session_id, readable, json.dumps({"question": SECRET})),
        )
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

    rows = await client.fetch_all(
        "SELECT run_id FROM public.agent_run_captures ORDER BY run_id"
    )
    assert [row["run_id"] for row in rows] == ["after", "unrelated"]


async def _context(client):
    """Current Context: a block from the secret exchange, one from the normal
    exchange, and a note the user wrote, which no message supports."""

    revision, secret, normal, note = uuid4(), uuid4(), uuid4(), uuid4()
    await client.execute(
        "INSERT INTO public.project_context_revisions (revision_id, project_id, "
        "revision_number, origin, domain_version, content_hash) "
        "VALUES (%s, 'project-1', 1, 'conversation', 1, %s)",
        (revision, "a" * 64),
    )
    for ordinal, (block, markdown, kind, support) in enumerate((
        (secret, "Ada was diagnosed with lupus.", "user_asserted", (1, "chat-1")),
        (normal, "Ada has a dentist visit.", "user_asserted", (3, "chat-1")),
        (note, "Ada asked to keep the lupus results private.", "human_asserted", None),
    )):
        await client.execute(
            "INSERT INTO public.project_context_blocks (block_id, project_id, section_key, "
            "markdown, content_hash, assertion_kind) VALUES (%s, 'project-1', 'notes', %s, %s, %s)",
            (block, markdown, "b" * 64, kind),
        )
        await client.execute(
            "INSERT INTO public.project_context_revision_blocks "
            "(revision_id, project_id, block_id, ordinal) VALUES (%s, 'project-1', %s, %s)",
            (revision, block, ordinal),
        )
        if support:
            await client.execute(
                "INSERT INTO public.project_context_block_supports "
                "(block_id, project_id, message_id, session_id, support_kind) "
                "VALUES (%s, 'project-1', %s, %s, 'user_message')",
                (block, *support),
            )
    await client.execute(
        "INSERT INTO public.project_contexts (project_id, user_name, current_revision_id) "
        "VALUES ('project-1', 'ada', %s)",
        (revision,),
    )
    return secret, normal, note


def _on_request(client, **chosen):
    # Through the store, as the maintenance service calls it.
    store = object.__new__(KnowledgeStore)
    store._message_lifecycle_writer = MessageLifecycleWriter(client, None)
    return store.forget_on_request(user_name="ada", project_id="project-1", **chosen)


async def _cleanup_work(client):
    from core.knowledge.db.readers.forget_reader import ForgetReader

    return await ForgetReader(client).get_forget_cleanup_work(
        user_name="ada", project_id="project-1"
    )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_user_forgets_words_without_a_chat_or_a_model(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    secret, normal, note = await _context(client)
    assert await _cleanup_work(client) == {"block_ids": [], "pending": False}

    outcome = await _on_request(client, values=("lupus",))

    # Every message with the word goes with its exchange, at once.
    assert {1, 2, 5} <= set(outcome.message_ids)
    assert 3 not in outcome.message_ids and 4 not in outcome.message_ids
    # Current blocks holding the word are named for the semantic job.
    assert set(outcome.block_ids) == {secret, note}
    record = await client.fetch_one(
        "SELECT origin, request_message_ids, values FROM public.project_forget_records"
    )
    assert record == {"origin": "user", "request_message_ids": [], "values": ["lupus"]}
    work = await _cleanup_work(client)
    assert set(work["block_ids"]) == {secret, note} and work["pending"] is True

    # Asking again finds nothing new and records nothing.
    assert await _on_request(client, values=("lupus",)) is None
    assert len(await client.fetch_all("SELECT 1 FROM public.project_forget_records")) == 1


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_forgetting_a_context_block_forgets_the_messages_behind_it(real_postgres_client):
    client = real_postgres_client
    await _seed(client)
    _secret, normal, note = await _context(client)

    outcome = await _on_request(client, block_ids=(normal,))
    assert set(outcome.message_ids) == {3, 4} and outcome.block_ids == (normal,)

    # A note the user wrote has no messages; it is still named for removal.
    outcome = await _on_request(client, block_ids=(note,))
    assert outcome.message_ids == () and outcome.block_ids == (note,)
    assert set((await _cleanup_work(client))["block_ids"]) == {normal, note}


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_request_that_matches_nothing_or_an_old_block_records_nothing(
    real_postgres_client,
):
    client = real_postgres_client
    await _seed(client)
    await _context(client)

    assert await _on_request(client, values=("nowhere to be found",)) is None
    with pytest.raises(LookupError):
        await _on_request(client, values=("lupus",), block_ids=(uuid4(),))
    with pytest.raises(ValueError):
        await _on_request(client, values=("ab",))
    with pytest.raises(ValueError):
        await _on_request(client)
    assert await client.fetch_all("SELECT 1 FROM public.project_forget_records") == []
    assert await client.fetch_all(
        "SELECT 1 FROM public.messages WHERE lifecycle_state = 'forgotten'"
    ) == []


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_block_a_chat_forget_left_in_context_is_still_cleanup_work(
    real_postgres_client,
):
    client = real_postgres_client
    await _seed(client)
    secret, _normal, _note = await _context(client)

    # The Context model forgot message 1 but kept the block it supports.
    assert set(await _forget(client, 1)) >= {1, 2}
    record = await client.fetch_one("SELECT origin FROM public.project_forget_records")
    assert record == {"origin": "conversation"}
    assert (await _cleanup_work(client))["block_ids"] == [secret]
    # The same request again is one record.
    assert await _forget(client, 1) == []
    assert len(await client.fetch_all("SELECT 1 FROM public.project_forget_records")) == 1


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_forget_must_say_who_asked_and_what_goes():
    writer = MessageLifecycleWriter(None, None)

    # A forget found in conversation is tied to the message that asked.
    with pytest.raises(ValueError, match="request message"):
        await writer.forget_messages(
            user_name="ada", project_id="project-1", values=("lupus",),
            message_ids=(), block_ids=(),
        )
    with pytest.raises(ValueError, match="Say what to forget"):
        await writer.forget_on_request(user_name="ada", project_id="project-1")
