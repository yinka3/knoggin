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
