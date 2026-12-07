import pytest

from core.agent.brain_outcomes import (
    BrainOutcome,
    Rewording,
    ToolUse,
    VocabularyResult,
    tool_key,
    vocabulary_key,
)
from core.agent.brain_store import BrainStore

_DB = vocabulary_key("db", "postgres")


async def _seed(client):
    await client.execute(
        "INSERT INTO public.agents (agent_id, user_name, name) VALUES "
        "('agent-1', 'ada', 'Researcher'), ('agent-2', 'bob', 'Helper')"
    )


async def _item(client, key):
    return await client.fetch_one(
        "SELECT status, strength, uses, successes, failures, learned_in, "
        "last_confirmed_at IS NOT NULL AS confirmed "
        "FROM public.brain_items WHERE item_key = %s",
        (key,),
    )


def _store(client, user_name="ada", agent_id="agent-1"):
    return BrainStore(client, user_name=user_name, agent_id=agent_id)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_tool_counts_accumulate_and_become_active_after_three_calls(
    real_postgres_client,
):
    await _seed(real_postgres_client)
    store = _store(real_postgres_client)
    use = ToolUse("past_conversations", "search_episodes", 2, 1)

    await store.record(BrainOutcome(tool_uses=[use]), project_id="knoggin")
    first = await _item(real_postgres_client, tool_key(use.question_type, use.tool))
    await store.record(BrainOutcome(tool_uses=[use]), project_id="thesis")
    second = await _item(real_postgres_client, tool_key(use.question_type, use.tool))

    assert (first["status"], first["uses"], first["successes"]) == ("candidate", 2, 1)
    assert first["strength"] == pytest.approx(0.5)  # (1 + 1) / (2 + 2)
    assert (second["status"], second["uses"], second["successes"]) == ("active", 4, 2)
    assert sorted(second["learned_in"]) == ["knoggin", "thesis"]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_rewording_becomes_active_vocabulary_and_failures_retire_it(
    real_postgres_client,
):
    await _seed(real_postgres_client)
    store = _store(real_postgres_client)
    seen = BrainOutcome(rewordings=[Rewording("db", "postgres")])

    await store.record(seen, project_id="knoggin")
    assert (await _item(real_postgres_client, _DB))["status"] == "candidate"
    assert await store.active_vocabulary() == ()

    await store.record(seen, project_id="knoggin")
    item = await _item(real_postgres_client, _DB)
    assert (item["status"], item["successes"], item["confirmed"]) == ("active", 2, True)
    assert await store.active_vocabulary() == ({
        "item_key": _DB, "user_term": "db", "canonical_term": "postgres",
        "learned_in": ["knoggin"], "strength": pytest.approx(2 / 3),
    },)

    missed = BrainOutcome(vocabulary_results=[VocabularyResult(_DB, cited=False)] * 3)
    await store.record(missed, project_id="knoggin")
    await store.record(missed, project_id="knoggin")
    item = await _item(real_postgres_client, _DB)
    assert (item["uses"], item["failures"], item["status"]) == (6, 6, "retired")
    assert await store.active_vocabulary() == ()


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_items_belong_to_one_agent_of_its_own_user(real_postgres_client):
    await _seed(real_postgres_client)
    outcome = BrainOutcome(tool_uses=[ToolUse("web", "search_web", 1, 1)])

    # bob does not own agent-1: nothing is written for him.
    await _store(real_postgres_client, user_name="bob").record(outcome, project_id="p")
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.brain_items"
    ) == {"count": 0}
    await _store(real_postgres_client).record(BrainOutcome(), project_id="p")

    await _store(real_postgres_client).record(outcome, project_id="p")
    await real_postgres_client.execute("DELETE FROM public.agents WHERE agent_id = 'agent-1'")
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.brain_items"
    ) == {"count": 0}


async def _seed_conversation(client):
    await client.execute(
        "INSERT INTO public.projects (project_id, user_name, name, domain_config) VALUES "
        "('p1', 'ada', 'P1', '{}'::jsonb), ('p2', 'ada', 'P2', '{}'::jsonb)"
    )
    await client.execute(
        "INSERT INTO public.sessions (session_id, user_name, project_id) VALUES "
        "('s1', 'ada', 'p1'), ('s2', 'ada', 'p2')"
    )
    await client.execute(
        "INSERT INTO public.messages (user_name, session_id, message_id, project_id, role, "
        "content, user_msg_id) VALUES "
        "('ada', 's1', 101, 'p1', 'user', 'the DB', NULL), "
        "('ada', 's1', 102, 'p1', 'assistant', 'Answer', 101), "
        "('ada', 's1', 103, 'p1', 'user', 'Postgres backup', NULL), "
        "('ada', 's2', 201, 'p2', 'user', 'the DB again', NULL)"
    )


async def _supports(client):
    rows = await client.fetch_all(
        "SELECT ref_id FROM public.brain_item_supports ORDER BY ref_id"
    )
    return [row["ref_id"] for row in rows]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_forgetting_the_messages_an_item_was_learned_from_forgets_it(
    real_postgres_client,
):
    from core.knowledge.db.writers.message_lifecycle_writer import (
        MessageLifecycleWriter,
    )

    client = real_postgres_client
    await _seed(client)
    await _seed_conversation(client)
    store = _store(client)
    seen = BrainOutcome(rewordings=[Rewording("db", "postgres")])
    await store.record(seen, project_id="p1", support_message_id=101)
    await store.record(seen, project_id="p1", support_message_id=103)
    # A search the learned meaning helped confirms it, and cites that run too.
    await store.record(
        BrainOutcome(vocabulary_results=[VocabularyResult(_DB, cited=True)]),
        project_id="p1", support_message_id=103,
    )
    assert await _supports(client) == ["101", "103"]
    assert (await _item(client, _DB))["status"] == "active"

    writer = MessageLifecycleWriter(client, None)
    await writer.forget_messages(
        user_name="ada", project_id="p1", values=(), message_ids=(101,), block_ids=(),
    )
    # Still supported by another message, but its evidence changed.
    assert await _supports(client) == ["103"]
    assert (await _item(client, _DB))["status"] == "suspended"
    assert await store.active_vocabulary() == ()

    await writer.forget_messages(
        user_name="ada", project_id="p1", values=(), message_ids=(103,), block_ids=(),
    )
    assert await _item(client, _DB) is None


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_an_edited_message_suspends_what_it_taught(real_postgres_client):
    from core.agent.brain_store import mark_messages_changed_in_brain

    client = real_postgres_client
    await _seed(client)
    await _seed_conversation(client)
    store = _store(client)
    seen = BrainOutcome(rewordings=[Rewording("db", "postgres")])
    await store.record(seen, project_id="p1", support_message_id=101)
    await store.record(seen, project_id="p1", support_message_id=101)
    assert (await _item(client, _DB))["status"] == "active"

    async with client.transaction() as cursor:
        await mark_messages_changed_in_brain(cursor, project_id="p1", message_ids=[999])
    assert (await _item(client, _DB))["status"] == "active"  # not its message
    async with client.transaction() as cursor:
        await mark_messages_changed_in_brain(cursor, project_id="p1", message_ids=[101])
    assert (await _item(client, _DB))["status"] == "suspended"

    # New evidence for the same meaning brings it back.
    await store.record(seen, project_id="p1", support_message_id=103)
    assert (await _item(client, _DB))["status"] == "active"


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_deleting_a_project_forgets_what_was_learned_only_there(real_postgres_client):
    from core.knowledge.db.writers.project_deletion_writer import ProjectDeletionWriter

    client = real_postgres_client
    await _seed(client)
    await _seed_conversation(client)
    store = _store(client)
    await store.record(
        BrainOutcome(rewordings=[Rewording("db", "postgres")]),
        project_id="p2", support_message_id=201,
    )
    use = ToolUse("web", "search_web", 1, 1)
    await store.record(BrainOutcome(tool_uses=[use]), project_id="p1")
    await store.record(BrainOutcome(tool_uses=[use]), project_id="p2")

    assert await ProjectDeletionWriter(client).delete_project(user_name="ada", project_id="p2")

    assert await _item(client, _DB) is None
    # A track record stays, without the deleted project's label.
    assert (await _item(client, tool_key("web", "search_web")))["learned_in"] == ["p1"]
