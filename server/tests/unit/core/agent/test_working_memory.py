from types import SimpleNamespace

import pytest

from core.agent.system_prompt import get_agent_prompt
from core.agent.working_memory import select_working_memory

PROJECTS = {
    "knoggin": {"name": "Knoggin", "description": ""},
    "thesis": {"name": "Thesis", "description": "literature review on urban heat islands"},
}


def _item(item_id, layer, payload, *, learned_in=("knoggin",), strength=0.8,
          uses=9, successes=8, failures=0):
    return {
        "item_id": item_id, "layer": layer, "item_key": item_id, "payload": payload,
        "learned_in": list(learned_in), "strength": strength, "uses": uses,
        "successes": successes, "failures": failures,
    }


ITEMS = [
    _item("proc", "procedure", {
        "when": "what was decided about something",
        "steps": ["search_episodes", "read_episode_messages", "cite the messages"],
        "pitfall": "search_knowledge_messages alone misses indirect decisions.",
        "keywords": ["decide", "decision"],
    }, learned_in=("knoggin", "thesis")),
    _item("proc-code", "procedure", {
        "when": "where something is in the code", "steps": ["grep_project_files"],
        "keywords": ["code"],
    }),
    _item("vocab", "vocabulary", {"user_term": "sarah", "canonical_term": "sarah okafor"},
          learned_in=("thesis",), strength=0.9),
    _item("tools", "track_record", {"question_type": "past_conversations",
                                     "tool": "search_episodes"}, uses=14, successes=11,
          strength=0.75),
    _item("tools-weak", "track_record", {"question_type": "web", "tool": "search_web"},
          uses=3, successes=3, strength=0.8),
    _item("dates", "track_record", {
        "kind": "domain", "topic": "Dates", "keywords": ["decide", "when", "date"],
        "lesson": "wrong before; read the source message before stating one.",
    }),
    _item("brief", "user_model", {"statement": "want the conclusion first, briefly"},
          uses=7, successes=6, strength=0.7),
]


@pytest.mark.unit
@pytest.mark.no_network
def test_only_items_bearing_on_the_question_are_shown_with_their_record():
    memory = select_working_memory(
        ITEMS, query="What did we decide about Sarah's methods chapter?",
        project_id="thesis", projects=PROJECTS,
    )

    assert memory.lines == [
        "- [BR1] Approach that has worked (held up 8 of 9) for what was decided about "
        "something: search_episodes; read_episode_messages; cite the messages. "
        "Pitfall: search_knowledge_messages alone misses indirect decisions.",
        '- [BR2] "sarah" here usually means sarah okafor.',
        "- [BR3] Dates: wrong before; read the source message before stating one. "
        "[learned in Knoggin]",
        "- [BR4] For past conversations, search_episodes results were used 11 of 14 times. "
        "[learned in Knoggin]",
        "- [BR5] The user tends to: want the conclusion first, briefly (held up 6 of 7) "
        "[learned in Knoggin]",
    ]
    # The code procedure did not match; weak tool statistics stay hidden.
    assert memory.shown_item_ids == ["proc", "vocab", "dates", "tools", "brief"]
    # Each line has a label the answer can cite.
    assert memory.handles == {
        "BR1": "proc", "BR2": "vocab", "BR3": "dates", "BR4": "tools", "BR5": "brief",
    }
    # The domain lesson is marked, so its answer can be checked for a source.
    assert memory.lesson_handles == ["BR3"]
    assert memory.lessons == {
        "BR3": "Dates: wrong before; read the source message before stating one."
    }


@pytest.mark.unit
@pytest.mark.no_network
def test_a_label_names_the_other_project_and_its_description():
    memory = select_working_memory(
        [ITEMS[-1] | {"learned_in": ["thesis"]}], query="hi", project_id="home",
        projects=PROJECTS,
    )
    assert memory.text() == (
        "- [BR1] The user tends to: want the conclusion first, briefly (held up 6 of 7) "
        "[learned in Thesis (literature review on urban heat islands)]"
    )
    unknown = select_working_memory(
        [ITEMS[-1] | {"learned_in": ["deleted"], "uses": 0}], query="hi",
        project_id="home", projects=PROJECTS,
    )
    assert unknown.text() == "- [BR1] The user tends to: want the conclusion first, briefly"
    assert select_working_memory([], query="hi", project_id="p", projects={}).text() == ""


@pytest.mark.unit
@pytest.mark.no_network
def test_working_memory_is_framed_as_tendencies_below_context():
    prompt = get_agent_prompt(user_name="ada", working_memory="- The user tends to: x")
    assert "<working_memory>" in prompt and "not facts" in prompt
    assert "list the label of every line your answer" in prompt
    assert "<working_memory>" not in get_agent_prompt(user_name="ada")


@pytest.mark.unit
@pytest.mark.no_network
async def test_the_executor_loads_working_memory_and_never_fails_on_it(monkeypatch):
    from core.agent.executor import AgentExecutor

    class Store:
        fail = False

        def __init__(self, client, *, user_name, agent_id):
            pass

        async def active_items(self):
            if Store.fail:
                raise RuntimeError("database down")
            return [ITEMS[-1]]

        async def project_labels(self, project_ids):
            return PROJECTS

    monkeypatch.setattr("core.agent.executor.BrainStore", Store)

    def executor(*, postgres=True, agent_id="agent-1"):
        instance = AgentExecutor.__new__(AgentExecutor)
        instance.tools = SimpleNamespace(postgres=object() if postgres else None)
        instance.ctx = SimpleNamespace(
            user_name="ada", project_id="knoggin", user_query="hi", is_community=False,
            agent=SimpleNamespace(config=SimpleNamespace(id=agent_id)),
            working_memory="", brain_items_shown=[], brain_handles={},
            question_type_guess=None,
        )
        return instance

    loaded = executor()
    await loaded._load_working_memory()
    assert loaded.ctx.working_memory.startswith("- [BR1] The user tends to")
    assert loaded.ctx.brain_items_shown == ["brief"]
    assert loaded.ctx.brain_handles == {"BR1": "brief"}

    Store.fail = True
    for quiet in (executor(), executor(postgres=False), executor(agent_id="")):
        await quiet._load_working_memory()
        assert quiet.ctx.working_memory == "" and quiet.ctx.brain_items_shown == []
