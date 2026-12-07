from uuid import uuid4

import pytest

from common.schema.semantic_window import (
    SemanticWindowMessage,
    SemanticWindowOrigin,
    SemanticWindowRecord,
    SemanticWindowStage,
)
from core.agent.brain_consolidation import BrainConsolidation, BrainConsolidator
from core.knowledge.db.writers.semantic_window_writer import SemanticWindowWriter

_OLD_ITEM = "00000000-0000-0000-0000-0000000000b1"


class ScriptedLLM:
    def __init__(self, replies):
        self.replies = replies
        self.calls = []

    async def generate_structured(self, *, response_model, system, user, model, temperature):
        self.calls.append(user)
        reply = next((value for key, value in self.replies.items() if key in user), {})
        return response_model.model_validate(reply)


async def _seed(client):
    await client.execute(
        """
        INSERT INTO public.agents (agent_id, user_name, name, is_default) VALUES
            ('agent-1', 'ada', 'Researcher', true), ('agent-2', 'ada', 'Helper', false);
        INSERT INTO public.sessions (session_id, user_name, project_id, agent_id) VALUES
            ('s1', 'ada', 'project-1', NULL), ('s2', 'ada', 'project-1', 'agent-2');
        INSERT INTO public.messages (
            user_name, session_id, message_id, project_id, role, content, user_msg_id,
            lifecycle_state, exchange_state, exchange_outcome, exchange_closed_at_ms
        ) VALUES
            ('ada', 's1', 101, 'project-1', 'user', 'Too long. Keep answers short please.',
             NULL, 'sealed', 'closed', 'assistant_final', 101),
            ('ada', 's1', 102, 'project-1', 'assistant', 'Sure, short from now on.',
             101, 'sealed', 'open', NULL, NULL),
            ('ada', 's2', 103, 'project-1', 'user', 'Helper chat hello',
             NULL, 'sealed', 'closed', 'user_only', 103);
        """
    )
    # agent-1 was shown that the user wants detail while answering message 101.
    await client.execute(
        "INSERT INTO public.brain_items (item_id, user_name, agent_id, layer, item_key, "
        "status, payload, learned_in, strength, uses, successes) VALUES "
        "(%s, 'ada', 'agent-1', 'user_model', 'user:wants detail', 'active', "
        "'{\"statement\": \"wants detailed answers\"}', ARRAY['project-1'], 0.7, 3, 2)",
        (_OLD_ITEM,),
    )
    await client.execute(
        "INSERT INTO public.brain_item_exposures (item_id, project_id, user_message_id) "
        "VALUES (%s, 'project-1', 101)",
        (_OLD_ITEM,),
    )
    window = SemanticWindowRecord(
        window_id=uuid4(), user_name="ada", project_id="project-1",
        origin=SemanticWindowOrigin.CONVERSATION, stage=SemanticWindowStage.CLAIMED,
        domain_version=1, policy_snapshot={"semantic_window_tokens": 128_000},
        source_token_count=100, token_estimator="test-counter", token_estimator_version="1",
    )
    members = [
        SemanticWindowMessage(message_id=101, session_id="s1", exchange_user_message_id=101,
                              role="user", ordinal=0),
        SemanticWindowMessage(message_id=102, session_id="s1", exchange_user_message_id=101,
                              role="assistant", ordinal=1),
        SemanticWindowMessage(message_id=103, session_id="s2", exchange_user_message_id=103,
                              role="user", ordinal=2),
    ]
    assert (await SemanticWindowWriter(client).claim_window(window, members)).claimed
    return str(window.window_id)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_window_teaches_each_agent_once_from_its_own_messages(real_postgres_client):
    client = real_postgres_client
    window_id = await _seed(client)
    llm = ScriptedLLM({
        "Keep answers short": {
            "user_model": [{"statement": "wants short answers", "evidence": ["M1"]}],
            # Cites a message outside the window: dropped.
            "procedures": [{"when": "anything", "steps": ["guess"], "keywords": ["x"],
                            "evidence": ["M9"]}],
            "judgments": [{"item": "B1", "verdict": "pushed_back"},
                          {"item": "B7", "verdict": "retire"}],
            "open_loops": [{"kind": "follow_up",
                            "statement": "Ask whether the shorter format works.",
                            "evidence": ["M2"]}],
        },
    })
    consolidator = BrainConsolidator(llm, postgres=client)

    result = await consolidator.consolidate_window(
        window_id=window_id, user_name="ada", project_id="project-1"
    )

    assert result == {"agents": 2, "applied": 3}
    # Each agent saw only its own conversation.
    researcher, helper = sorted(llm.calls, key=lambda call: "Helper chat" in call)
    assert "[M1] user: Too long." in researcher and "Helper chat" not in researcher
    assert "[B1] user tends to: wants detailed answers (shown for M1)" in researcher
    assert "[M1] user: Helper chat hello" in helper

    items = {
        row["item_key"]: row for row in await client.fetch_all(
            "SELECT item_key, status, successes, failures, learned_in FROM public.brain_items"
        )
    }
    assert items["user:wants short answers"]["status"] == "candidate"
    assert items["user:wants short answers"]["learned_in"] == ["project-1"]
    # Push-back retires a statement about the user outright.
    assert (items["user:wants detail"]["status"], items["user:wants detail"]["failures"]) == (
        "retired", 1,
    )
    assert len(items) == 2
    supports = await client.fetch_all(
        "SELECT ref_id FROM public.brain_item_supports ORDER BY ref_id"
    )
    assert [row["ref_id"] for row in supports] == ["101"]
    assert await client.fetch_one(
        "SELECT bool_and(judged) AS judged FROM public.brain_item_exposures"
    ) == {"judged": True}
    loop = await client.fetch_one(
        "SELECT statement, source_session_id, source_message_id, agent_id, at_next_session "
        "FROM public.project_open_loops"
    )
    assert loop == {
        "statement": "Ask whether the shorter format works.", "source_session_id": "s1",
        "source_message_id": 101, "agent_id": "agent-1", "at_next_session": True,
    }

    # A repeated finalization never applies the same window twice.
    again = await consolidator.consolidate_window(
        window_id=window_id, user_name="ada", project_id="project-1"
    )
    assert again == {"agents": 0, "applied": 0} and len(llm.calls) == 2


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_second_window_makes_a_proposal_active_and_a_failed_call_is_contained(
    real_postgres_client,
):
    client = real_postgres_client
    window_id = await _seed(client)

    class FailingForHelper(ScriptedLLM):
        async def generate_structured(self, **kwargs):
            if "Helper chat" in kwargs["user"]:
                raise RuntimeError("provider down")
            return await super().generate_structured(**kwargs)

    proposal = {"user_model": [{"statement": "wants short answers", "evidence": ["M1"]}]}
    llm = FailingForHelper({"Keep answers short": proposal})
    result = await BrainConsolidator(llm, postgres=client).consolidate_window(
        window_id=window_id, user_name="ada", project_id="project-1"
    )
    assert result == {"agents": 2, "applied": 1}

    # Confirmed again by a later window: two successes make it active.
    async with client.transaction() as cursor:
        from core.agent.brain_store import BrainStore

        store = BrainStore(client, user_name="ada", agent_id="agent-1")
        await store.learn(
            cursor, layer="user_model", key="user:wants short answers",
            payload={"statement": "wants short answers"}, project_id="project-1",
            evidence_message_ids=[102],
        )
        item = await client.fetch_one(
            "SELECT item_id FROM public.brain_items WHERE item_key = 'user:wants short answers'"
        )
    async with client.transaction() as cursor:
        await store.rescore(cursor, [str(item["item_id"])])
    assert (await client.fetch_one(
        "SELECT status FROM public.brain_items WHERE item_key = 'user:wants short answers'"
    )) == {"status": "active"}


@pytest.mark.unit
@pytest.mark.no_network
def test_the_reply_shape_is_bounded():
    with pytest.raises(ValueError):
        BrainConsolidation.model_validate({
            "user_model": [{"statement": "x", "evidence": []}],
        })
    with pytest.raises(ValueError):
        BrainConsolidation.model_validate({"judgments": [{"item": "B1", "verdict": "maybe"}]})
    assert BrainConsolidation.model_validate({}).judgments == []
