from types import SimpleNamespace

import pytest

from core.agent.system_prompt import get_agent_prompt
from core.knowledge.retrieval import KnowledgeRetrieval
from core.project.salience import cited_targets, focus_text


@pytest.mark.unit
@pytest.mark.no_network
def test_cited_references_name_messages_entities_and_relationship_ends():
    records = {
        "relationship:r1": {"source_entity_id": 7, "target_entity_id": "8"},
        "path:p1": {"entity_a_id": 9, "entity_b_id": None},
    }
    message_ids, entity_ids = cited_targets(
        [
            "message:p1:chat-1:41", "message:p1:chat:with:colons:42", "message:p1:c:x",
            "message:p1:chat-1:41", "entity:3", "entity:0", "entity:abc",
            "relationship:r1", "path:p1", "relationship:missing", "document:d:0",
        ],
        records.get,
    )
    assert message_ids == [41, 42]
    assert entity_ids == [3, 7, 8, 9]


@pytest.mark.unit
@pytest.mark.no_network
def test_the_focus_is_shown_as_a_place_to_look_not_evidence():
    text = focus_text([{"canonical_name": "Sarah Okafor", "topic": "People"}])
    assert text == "- Sarah Okafor (topic: People)"
    prompt = get_agent_prompt(user_name="ada", project_focus=text)
    assert "<project_focus>" in prompt and "it is\nnot evidence" in prompt
    assert "- Sarah Okafor (topic: People)" in prompt
    assert "<project_focus>" not in get_agent_prompt(user_name="ada")


def _retrieval(scores):
    class Store:
        async def forgotten_name_notes(self, **kwargs):
            return []

        async def search_entity(self, query, **kwargs):
            assert kwargs["limit"] == 20  # a wider pool than the 2 asked for
            return [{"entity_id": entity_id, "canonical_name": f"E{entity_id}",
                     "aliases": []} for entity_id in (1, 2, 3)]

        async def entity_salience(self, entity_ids, *, user_name, project_id):
            assert (entity_ids, user_name, project_id) == ([1, 2, 3], "ada", "p1")
            if scores is None:
                raise RuntimeError("database down")
            return scores

    return KnowledgeRetrieval(
        project_id="p1", readable_project_ids=["p1"], user_name="ada",
        entities=SimpleNamespace(), embedding_service=SimpleNamespace(),
        knowledge_store=Store(),
    )


@pytest.mark.unit
@pytest.mark.no_network
async def test_entity_search_puts_the_projects_focus_first_and_keeps_recency_for_ties():
    results = await _retrieval({3: 2.0, 2: 0.5}).search_entities("E", limit=2)
    assert [row["entity_id"] for row in results] == [3, 2]
    # Unscored entities keep the most-recent-first order.
    results = await _retrieval({}).search_entities("E", limit=2)
    assert [row["entity_id"] for row in results] == [1, 2]
    # Without salience the search still answers, most recent first.
    results = await _retrieval(None).search_entities("E", limit=2)
    assert [row["entity_id"] for row in results] == [1, 2]


@pytest.mark.unit
@pytest.mark.no_network
async def test_the_executor_shows_the_focus_and_records_citations_without_failing(
    monkeypatch,
):
    from core.agent.executor import AgentExecutor

    calls = []

    class Store:
        def __init__(self, client, *, user_name, project_id):
            calls.append(("store", user_name, project_id))

        async def focus(self):
            if fail:
                raise RuntimeError("database down")
            return [{"canonical_name": "Postgres", "topic": "Infrastructure"}]

        async def record_citations(self, **kwargs):
            if fail:
                raise RuntimeError("database down")
            calls.append(("cited", kwargs))

    monkeypatch.setattr("core.agent.executor_context.SalienceStore", Store)

    def executor(community=False, message_id=41, cited=("message:p1:c:12", "entity:3")):
        instance = AgentExecutor.__new__(AgentExecutor)
        instance.tools = SimpleNamespace(postgres=object())
        instance.ctx = SimpleNamespace(
            user_name="ada", project_id="p1", run_id="run-1", is_community=community,
            user_message_id=message_id, cited_references=cited, project_focus="",
            notebook=SimpleNamespace(research_record=lambda reference: None),
        )
        return instance

    fail = False
    run = executor()
    await run._load_project_focus()
    assert run.ctx.project_focus == "- Postgres (topic: Infrastructure)"
    await run._record_salience()
    assert calls[-1] == ("cited", {
        "agent_run_id": "run-1", "question_message_id": 41,
        "message_ids": [12], "entity_ids": [3],
    })

    calls.clear()
    for quiet in (executor(community=True), executor(message_id=None), executor(cited=())):
        await quiet._load_project_focus()
        await quiet._record_salience()
    assert all(call[0] == "store" for call in calls)
    assert not any(call[0] == "cited" for call in calls)
    assert executor(community=True)._salience_store() is None

    fail = True
    broken = executor()
    await broken._load_project_focus()
    await broken._record_salience()
    assert broken.ctx.project_focus == ""
