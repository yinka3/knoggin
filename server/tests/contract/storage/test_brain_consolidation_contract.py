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
    # agent-1 followed that the user wants detail while answering message 101.
    await client.execute(
        "INSERT INTO public.brain_items (item_id, user_name, agent_id, layer, item_key, "
        "status, payload, learned_in, strength, uses, successes) VALUES "
        "(%s, 'ada', 'agent-1', 'user_model', 'user:wants detail', 'active', "
        "'{\"statement\": \"wants detailed answers\"}', ARRAY['project-1'], 0.7, 3, 2)",
        (_OLD_ITEM,),
    )
    await client.execute(
        "INSERT INTO public.brain_item_exposures (item_id, project_id, user_message_id, used) "
        "VALUES (%s, 'project-1', 101, true)",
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
    assert "[B1] user tends to: wants detailed answers (followed for M1)" in researcher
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


async def _item(client, item_id, layer, key, status, payload, strength, successes=1):
    import json

    await client.execute(
        "INSERT INTO public.brain_items (item_id, user_name, agent_id, layer, item_key, "
        "status, payload, learned_in, strength, uses, successes) VALUES "
        "(%s, 'ada', 'agent-1', %s, %s, %s, %s::jsonb, ARRAY['project-0'], %s, 0, %s)",
        (item_id, layer, key, status, json.dumps(payload), strength, successes),
    )
    await client.execute(
        "INSERT INTO public.brain_item_supports (item_id, support_kind, ref_id, project_id) "
        "VALUES (%s, 'message', '999', 'project-1')",
        (item_id,),
    )


_CANDIDATE = "00000000-0000-0000-0000-0000000000c1"
_ACTIVE = "00000000-0000-0000-0000-0000000000c2"
_RETIRED = "00000000-0000-0000-0000-0000000000c3"
_DOMAIN = "00000000-0000-0000-0000-0000000000c4"


async def _items(client):
    return {
        str(row["item_id"]): row for row in await client.fetch_all(
            "SELECT item_id, item_key, status, payload, successes, failures, learned_in, "
            "(SELECT array_agg(ref_id ORDER BY ref_id) FROM public.brain_item_supports AS s "
            " WHERE s.item_id = i.item_id) AS supports "
            "FROM public.brain_items AS i"
        )
    }


async def _run_window(client, reply):
    llm = ScriptedLLM({"Keep answers short": reply})
    result = await BrainConsolidator(llm, postgres=client).consolidate_window(
        window_id=await _seed_with_lessons(client), user_name="ada", project_id="project-1"
    )
    return result, llm.calls


async def _seed_with_lessons(client):
    window_id = await _seed(client)
    # Listed after the shown B1, strongest first: B2, B3, B4.
    await _item(client, _ACTIVE, "procedure", "procedure:finding code", "active",
                {"when": "finding code", "steps": ["grep"], "keywords": ["code"]}, 0.9, 3)
    await _item(client, _DOMAIN, "track_record", "domain:versions", "active",
                {"kind": "domain", "topic": "versions", "lesson": "read the lockfile",
                 "keywords": ["version"]}, 0.8, 3)
    await _item(client, _CANDIDATE, "procedure", "procedure:what was decided", "candidate",
                {"when": "what was decided", "steps": ["search episodes"],
                 "keywords": ["decided"]}, 0.5)
    await _item(client, _RETIRED, "track_record", "domain:dates", "retired",
                {"kind": "domain", "topic": "dates", "lesson": "old lesson",
                 "keywords": ["date"]}, 0.1)
    return window_id


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_proposal_confirms_a_key_only_when_it_says_the_same_thing(real_postgres_client):
    client = real_postgres_client
    result, calls = await _run_window(client, {
        "procedures": [
            # A candidate with other steps: the new version replaces it.
            {"when": "What was decided?", "steps": ["read messages"],
             "keywords": ["decided"], "evidence": ["M1"]},
            # An active item with other steps: nothing changes.
            {"when": "finding code", "steps": ["read every file"],
             "keywords": ["code"], "evidence": ["M1"]},
        ],
        "domain_lessons": [
            # The same lesson as the active item: it is confirmed.
            {"topic": "Versions", "lesson": "Read the lockfile.", "keywords": ["v"],
             "evidence": ["M2"]},
            # A retired item comes back only as a new candidate.
            {"topic": "dates", "lesson": "check the source", "keywords": ["date"],
             "evidence": ["M1"]},
        ],
    })

    assert "(unconfirmed)" in calls[0] and "[B2] procedure for finding code" in calls[0]
    assert result["applied"] == 3
    items = await _items(client)
    replaced = items[_CANDIDATE]
    assert replaced["payload"]["steps"] == ["read messages"]
    assert (replaced["status"], replaced["successes"], replaced["supports"]) == (
        "candidate", 1, ["101"],
    )
    assert replaced["learned_in"] == ["project-1"]
    kept = items[_ACTIVE]
    assert (kept["payload"]["steps"], kept["successes"], kept["status"]) == (
        ["grep"], 3, "active",
    )
    confirmed = items[_DOMAIN]
    assert (confirmed["successes"], sorted(confirmed["supports"])) == (4, ["102", "999"])
    assert sorted(confirmed["learned_in"]) == ["project-0", "project-1"]
    restarted = items[_RETIRED]
    assert (restarted["status"], restarted["successes"], restarted["failures"]) == (
        "candidate", 1, 0,
    )
    assert restarted["payload"]["lesson"] == "check the source"
    assert restarted["supports"] == ["101"]
    assert len(items) == 5  # no new keys


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_same_as_names_the_earlier_version_and_a_retired_item_can_be_replaced(
    real_postgres_client,
):
    client = real_postgres_client
    result, _ = await _run_window(client, {
        "judgments": [{"item": "B2", "verdict": "retire"}],
        "procedures": [
            # Other words for the unconfirmed B4: it takes the new wording.
            {"when": "past decisions", "steps": ["search episodes", "read messages"],
             "keywords": ["decision"], "evidence": ["M1"], "same_as": "B4"},
            # B2 was retired above, so the new version starts over.
            {"when": "finding code", "steps": ["read every file"],
             "keywords": ["code"], "evidence": ["M1"]},
            # same_as naming another kind of item, or nothing, is ignored.
            {"when": "short questions", "steps": ["answer"], "keywords": ["short"],
             "evidence": ["M1"], "same_as": "B1"},
        ],
        "domain_lessons": [
            # The established B3 keeps its own wording.
            {"topic": "package versions", "lesson": "check what is installed",
             "keywords": ["v"], "evidence": ["M2"], "same_as": "B3"},
            {"topic": "names", "lesson": "spell names as the user does",
             "keywords": ["name"], "evidence": ["M1"], "same_as": "B99"},
        ],
    })

    assert result["applied"] == 6
    items = await _items(client)
    merged = items[_CANDIDATE]
    assert merged["item_key"] == "procedure:what was decided"
    assert merged["payload"]["when"] == "past decisions"
    assert merged["successes"] == 2 and merged["supports"] == ["101", "999"]
    replaced = items[_ACTIVE]
    assert (replaced["status"], replaced["successes"], replaced["payload"]["steps"]) == (
        "candidate", 1, ["read every file"],
    )
    domain = items[_DOMAIN]
    assert domain["payload"]["lesson"] == "read the lockfile" and domain["successes"] == 4
    keys = {row["item_key"] for row in items.values()}
    assert {"procedure:short questions", "domain:names"} <= keys
    assert len(items) == 7


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_held_up_on_an_item_no_answer_followed_counts_as_a_confirm(
    real_postgres_client,
):
    client = real_postgres_client
    result, _ = await _run_window(client, {
        "judgments": [
            {"item": "B4", "verdict": "held_up", "evidence": ["M1"]},
            # Without evidence a listed item is not confirmed.
            {"item": "B3", "verdict": "held_up"},
            # Push-back counts only against items an answer followed.
            {"item": "B2", "verdict": "pushed_back", "evidence": ["M1"]},
        ],
    })

    assert result["applied"] == 1
    items = await _items(client)
    assert (items[_CANDIDATE]["successes"], items[_CANDIDATE]["status"]) == (2, "active")
    assert items[_DOMAIN]["successes"] == 3
    assert items[_ACTIVE]["failures"] == 0


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_suspended_item_comes_back_on_the_users_own_words_as_they_now_read(
    real_postgres_client,
):
    client = real_postgres_client
    window_id = await _seed(client)
    restored, other = (
        "00000000-0000-0000-0000-0000000000d1", "00000000-0000-0000-0000-0000000000d2",
    )
    for item_id, key, supports, age in (
        (restored, "user:wants brevity", ("101", "102"), 1),
        (other, "user:wants tables", ("103",), 2),
    ):
        await client.execute(
            "INSERT INTO public.brain_items (item_id, user_name, agent_id, layer, item_key, "
            "status, payload, learned_in, strength, successes, updated_at) VALUES "
            "(%s, 'ada', 'agent-1', 'user_model', %s, 'suspended', "
            "jsonb_build_object('statement', %s::text), ARRAY['project-1'], 0.6, 2, "
            "now() - make_interval(hours => %s))",
            (item_id, key, key.removeprefix("user:"), age),
        )
        for ref in supports:
            await client.execute(
                "INSERT INTO public.brain_item_supports (item_id, support_kind, ref_id, "
                "project_id) VALUES (%s, 'message', %s, 'project-1')",
                (item_id, ref),
            )
    llm = ScriptedLLM({"Keep answers short": {"judgments": [
        # B2's own evidence still says it: it comes back.
        {"item": "B2", "verdict": "confirm", "evidence": ["E1"]},
        # Another item's evidence does not count for B3.
        {"item": "B3", "verdict": "confirm", "evidence": ["E1"]},
    ]}})

    result = await BrainConsolidator(llm, postgres=client).consolidate_window(
        window_id=window_id, user_name="ada", project_id="project-1"
    )

    researcher = next(call for call in llm.calls if "Keep answers short" in call)
    assert "[B2] user tends to: wants brevity; evidence now reads:" in researcher
    assert "[E1] user: Too long. Keep answers short please." in researcher
    # The agent's reply is context, without a label to cite.
    assert "(assistant: Sure, short from now on.)" in researcher
    assert "[E2] user: Helper chat hello" in researcher
    assert result["applied"] == 1
    items = await _items(client)
    assert (items[restored]["status"], items[restored]["successes"]) == ("active", 2)
    assert items[restored]["supports"] == ["101", "102"]
    assert items[other]["status"] == "suspended"
