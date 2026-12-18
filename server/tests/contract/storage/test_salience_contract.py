import time
from types import SimpleNamespace
from uuid import uuid4

import pytest

from core.knowledge.db.writers.message_lifecycle_writer import MessageLifecycleWriter
from core.knowledge.store import KnowledgeStore
from core.project.salience import SalienceStore

HOUR_MS = 3_600_000
DAY_MS = 24 * HOUR_MS
_HASH = "a" * 64


async def _seed(client, now_ms):
    """Sarah (1), Postgres (2) and Old (3) in p1; p2 also knows Sarah."""

    await client.execute(
        "INSERT INTO public.projects (project_id, user_name, name, domain_config) VALUES "
        "('p1', 'ada', 'P1', '{}'::jsonb), ('p2', 'ada', 'P2', '{}'::jsonb)"
    )
    await client.execute(
        "INSERT INTO public.sessions (session_id, user_name, project_id) VALUES "
        "('chat-1', 'ada', 'p1'), ('chat-2', 'ada', 'p2')"
    )
    for entity_id, name in ((1, "Sarah Okafor"), (2, "Postgres"), (3, "Old Draft")):
        await client.execute(
            "INSERT INTO public.entities (entity_id, user_name, canonical_name) "
            "VALUES (%s, 'ada', %s)",
            (entity_id, name),
        )
    for project_id, entity_id, topic in (
        ("p1", 1, "People"), ("p1", 2, "Infrastructure"), ("p1", 3, "Writing"),
        ("p2", 1, "People"),
    ):
        await client.execute(
            "INSERT INTO public.project_entity_contexts "
            "(project_id, entity_id, user_name, entity_type, topic) "
            "VALUES (%s, %s, 'ada', 'thing', %s)",
            (project_id, entity_id, topic),
        )
    for message_id, session, project, role, reply_to, age_ms, entities in (
        (10, "chat-1", "p1", "user", None, HOUR_MS, [1]),
        (11, "chat-1", "p1", "assistant", 10, HOUR_MS, [2]),  # the agent's own words
        (12, "chat-1", "p1", "user", None, 0, [1, 2]),
        (13, "chat-1", "p1", "user", None, 28 * DAY_MS, [3]),  # two half-lives ago
        (14, "chat-1", "p1", "user", None, 0, []),
        (20, "chat-2", "p2", "user", None, 0, [1]),  # another project
    ):
        user = role == "user"
        await client.execute(
            """INSERT INTO public.messages
               (user_name, session_id, project_id, message_id, role, content,
                user_msg_id, timestamp_ms, exchange_state, exchange_outcome,
                exchange_closed_at_ms)
               VALUES ('ada', %s, %s, %s, %s, 'text', %s, %s, %s, %s, %s)""",
            (session, project, message_id, role, reply_to, now_ms - age_ms,
             "closed" if user else "open", "assistant_final" if user else None,
             now_ms if user else None),
        )
        for entity_id in entities:
            await client.execute(
                "INSERT INTO public.message_entity_refs (message_id, entity_id) "
                "VALUES (%s, %s)",
                (message_id, entity_id),
            )


def _store(client):
    return SalienceStore(client, user_name="ada", project_id="p1")


async def _scores(store, now_ms):
    return {
        row["canonical_name"]: round(row["score"], 2)
        for row in await store.scores(now_ms=now_ms)
    }


async def _forget(client, *message_ids):
    await MessageLifecycleWriter(client, None).forget_messages(
        user_name="ada", project_id="p1", values=(), message_ids=message_ids,
        block_ids=(),
    )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_user_mentions_count_decay_and_stay_in_their_project(real_postgres_client):
    now_ms = int(time.time() * 1000)
    await _seed(real_postgres_client, now_ms)
    store = _store(real_postgres_client)

    # Sarah twice, Postgres once (the agent's mention does not count), Old
    # once four weeks ago; p2's mention of Sarah stays in p2.
    assert await _scores(store, now_ms) == {
        "Sarah Okafor": 2.0, "Postgres": 1.0, "Old Draft": 0.25,
    }
    [focus] = await store.focus(now_ms=now_ms)
    assert (focus["canonical_name"], focus["topic"]) == ("Sarah Okafor", "People")
    assert [row["entity_id"] for row in await store.scores(
        entity_ids=[3, 2], now_ms=now_ms
    )] == [2, 3]
    assert await store.scores(entity_ids=[], now_ms=now_ms) == []
    # Entity search reads the same scores through the knowledge store.
    knowledge = SimpleNamespace(_postgres_client=real_postgres_client)
    assert await KnowledgeStore.entity_salience(
        knowledge, [3, 2, 99], user_name="ada", project_id="p1"
    ) == {2: pytest.approx(1.0, abs=0.01), 3: pytest.approx(0.25, abs=0.01)}
    assert await _scores(
        SalienceStore(real_postgres_client, user_name="ada", project_id="p2"), now_ms
    ) == {"Sarah Okafor": 1.0}
    # Past the lookback nothing counts.
    assert await _scores(store, now_ms + 120 * DAY_MS) == {}


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_citations_count_once_and_forgetting_takes_them_back(real_postgres_client):
    now_ms = int(time.time() * 1000)
    await _seed(real_postgres_client, now_ms)
    store = _store(real_postgres_client)

    for _ in range(2):  # repeating a run's citations changes nothing
        await store.record_citations(
            agent_run_id="run-1", question_message_id=14, message_ids=[11, 999],
            entity_ids=[3, 999],
        )
    # The cited reply mentions Postgres; Old was cited directly.
    scores = await _scores(store, now_ms)
    assert scores["Postgres"] == 1.5 and scores["Old Draft"] == 0.75

    # Forgetting the cited reply forgets its question (10) too: Sarah loses a
    # mention and Postgres the citation, at once.
    await _forget(real_postgres_client, 11)
    scores = await _scores(store, now_ms)
    assert scores["Sarah Okafor"] == 1.0 and scores["Postgres"] == 1.0
    assert scores["Old Draft"] == 0.75
    # Forgetting the question an answer cited for takes its citations back.
    await _forget(real_postgres_client, 14)
    assert (await _scores(store, now_ms))["Old Draft"] == 0.25
    assert await real_postgres_client.fetch_all(
        "SELECT * FROM public.project_salience_citations"
    ) == []

    # A forgotten question records nothing.
    await store.record_citations(
        agent_run_id="run-2", question_message_id=14, message_ids=[12], entity_ids=[1]
    )
    assert await real_postgres_client.fetch_all(
        "SELECT * FROM public.project_salience_citations"
    ) == []


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_the_current_context_counts_while_it_lasts(real_postgres_client):
    now_ms = int(time.time() * 1000)
    await _seed(real_postgres_client, now_ms)
    client = real_postgres_client
    first, second, block = uuid4(), uuid4(), uuid4()
    for revision_id, number, parent in ((first, 1, None), (second, 2, first)):
        await client.execute(
            "INSERT INTO public.project_context_revisions (revision_id, project_id, "
            "revision_number, parent_revision_id, origin, domain_version, content_hash) "
            "VALUES (%s, 'p1', %s, %s, 'conversation', 1, %s)",
            (revision_id, number, parent, _HASH),
        )
    await client.execute(
        "INSERT INTO public.project_context_blocks (block_id, project_id, section_key, "
        "markdown, content_hash, assertion_kind) "
        "VALUES (%s, 'p1', 'notes', 'Old Draft was dropped.', %s, 'user_asserted')",
        (block, _HASH),
    )
    await client.execute(
        "INSERT INTO public.project_context_revision_blocks "
        "(revision_id, project_id, block_id, ordinal) VALUES (%s, 'p1', %s, 0)",
        (first, block),
    )
    await client.execute(
        "INSERT INTO public.project_context_block_supports "
        "(block_id, project_id, message_id, session_id, support_kind) "
        "VALUES (%s, 'p1', 13, 'chat-1', 'user_message')",
        (block,),
    )
    await client.execute(
        "INSERT INTO public.project_contexts (project_id, user_name, current_revision_id) "
        "VALUES ('p1', 'ada', %s)",
        (first,),
    )
    store = _store(client)
    assert (await _scores(store, now_ms))["Old Draft"] == 0.75

    # A later revision without the block: the Context part goes at once.
    await client.execute(
        "UPDATE public.project_contexts SET current_revision_id = %s", (second,)
    )
    assert (await _scores(store, now_ms))["Old Draft"] == 0.25


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_merged_entities_count_for_the_one_kept_and_unknown_ones_never_show(
    real_postgres_client,
):
    now_ms = int(time.time() * 1000)
    await _seed(real_postgres_client, now_ms)
    client = real_postgres_client
    await client.execute(
        "INSERT INTO public.entities (entity_id, user_name, canonical_name) VALUES "
        "(4, 'ada', 'Sara O.'), (5, 'ada', 'Unknown Here')"
    )
    store = _store(client)
    await store.record_citations(
        agent_run_id="run-1", question_message_id=14, entity_ids=[4, 5]
    )
    await client.execute(
        "UPDATE public.entities SET status = 'redirected', redirect_entity_id = 1 "
        "WHERE entity_id = 4"
    )
    # Sara O. now counts for Sarah; p1 has no record of entity 5.
    scores = await _scores(store, now_ms)
    assert scores["Sarah Okafor"] == 2.5 and "Unknown Here" not in scores

    # A retired entity is never shown.
    await client.execute("UPDATE public.entities SET status = 'retired' WHERE entity_id = 1")
    assert "Sarah Okafor" not in await _scores(store, now_ms)
