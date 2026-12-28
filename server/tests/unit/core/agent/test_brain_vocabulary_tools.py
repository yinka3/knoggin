from types import SimpleNamespace

import pytest

from core.agent.brain_outcomes import BrainOutcome, ToolUse
from core.agent.tools.brain_vocabulary import BrainVocabularyTools

_DB = {
    "item_key": "db -> postgres", "user_term": "db", "canonical_term": "postgres",
    "learned_in": ["project-1"], "strength": 0.8,
}


class Harness(BrainVocabularyTools):
    def __init__(self, vocabulary=None, *, postgres=None, agent_id="agent-1"):
        self.project_id = "project-1"
        self.user_name = "ada"
        self.agent_id = agent_id
        self.postgres = postgres
        self.agent_run = SimpleNamespace(brain_vocabulary=vocabulary, pending_vocabulary=[])


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_learned_meaning_widens_the_search_and_is_remembered():
    tools = Harness((_DB,))

    assert await tools._expanded_query("search_knowledge_messages", "the DB backup") == (
        "the DB backup postgres"
    )
    assert await tools._reworded_queries("search_episodes", "the DB backup") == [
        "the postgres backup"
    ]
    assert tools.agent_run.pending_vocabulary == [
        ("search_knowledge_messages", "the DB backup", "db -> postgres"),
        ("search_episodes", "the DB backup", "db -> postgres"),
    ]
    assert await tools._expanded_query("search_knowledge_messages", "kitchen") == "kitchen"


@pytest.mark.unit
@pytest.mark.no_network
async def test_without_a_run_or_agent_searches_are_unchanged():
    tools = Harness((_DB,))
    tools.agent_run = None
    assert await tools._expanded_query("search_knowledge_messages", "the DB") == "the DB"

    default_agent = Harness(None, postgres=object(), agent_id="AGENT_IDENTITY")
    assert await default_agent._expanded_query("search_knowledge_messages", "the DB") == "the DB"
    assert default_agent.agent_run.brain_vocabulary == ()


@pytest.mark.unit
@pytest.mark.no_network
async def test_vocabulary_is_loaded_once_and_a_failed_load_changes_nothing(monkeypatch):
    loads = []

    async def active_vocabulary(self):
        loads.append(self.agent_id)
        return [_DB]

    monkeypatch.setattr(
        "core.agent.brain_store.BrainStore.active_vocabulary", active_vocabulary
    )
    tools = Harness(None, postgres=object())
    await tools._expanded_query("search_knowledge_messages", "the DB")
    await tools._expanded_query("search_knowledge_messages", "the DB")
    assert loads == ["agent-1"]

    async def broken(self):
        raise RuntimeError("database down")

    monkeypatch.setattr("core.agent.brain_store.BrainStore.active_vocabulary", broken)
    failing = Harness(None, postgres=object())
    assert await failing._expanded_query("search_knowledge_messages", "the DB") == "the DB"
    assert failing.agent_run.brain_vocabulary == ()


@pytest.mark.unit
@pytest.mark.no_network
async def test_the_executor_records_a_runs_lessons_without_ever_failing_it(monkeypatch):
    from core.agent.executor import AgentExecutor

    recorded = []

    class Store:
        def __init__(self, client, *, user_name, agent_id):
            self.scope = (user_name, agent_id)

        async def record(self, outcome, *, project_id, support_message_id):
            recorded.append((self.scope, project_id, support_message_id))
            if project_id == "fail":
                raise RuntimeError("database down")

    outcome = BrainOutcome(tool_uses=[ToolUse("web", "search_web", 1, 1)])
    monkeypatch.setattr("core.agent.executor_capture.BrainStore", Store)
    monkeypatch.setattr("core.agent.executor_context.BrainStore", Store)
    monkeypatch.setattr("core.agent.executor_capture.derive_outcome", lambda run: outcome)
    executor = AgentExecutor.__new__(AgentExecutor)
    executor.tools = SimpleNamespace(postgres=object())
    executor.ctx = SimpleNamespace(
        user_name="ada", project_id="project-1", user_message_id=41,
        is_community=False,
        agent=SimpleNamespace(config=SimpleNamespace(id="agent-1")),
    )

    await executor._record_brain_outcome()
    executor.ctx.project_id = "fail"
    await executor._record_brain_outcome()  # logged, not raised
    executor.tools = SimpleNamespace()
    await executor._record_brain_outcome()  # no database: nothing to do

    # What the run learns cites the user message it answered.
    assert recorded == [
        (("ada", "agent-1"), "project-1", 41),
        (("ada", "agent-1"), "fail", 41),
    ]
