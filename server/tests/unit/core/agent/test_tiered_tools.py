"""Tiered tool disclosure: working steps show the core tools in full and list
the rest one line each; load_tools shows a listed tool for the rest of the run."""

import json
from types import SimpleNamespace

import pytest

from common.schema.agent.tool_contracts import TOOL_SCHEMAS_BY_NAME
from common.schema.agent.tool_names import ALWAYS_SHOWN_TOOL_NAMES
from common.schema.settings import ToolSettings
from core.agent.executor import AgentExecutor
from core.agent.replay import replay
from core.agent.tools.registry import Tools, tiered_runtime_instructions
from tests.unit.core.agent.test_executor_loop_contract import (
    ScriptedLLM,
    completed_event,
    make_run,
    tool_call_event,
)
from tests.unit.core.agent.test_replay import capture_a_run, words

pytestmark = pytest.mark.no_network


class StepTools(SimpleNamespace):
    """The run's tools: the real load_tools and one listed tool."""

    load_tools = Tools.load_tools

    async def list_project_files(self, **_kwargs):
        return {"files": [{"path": "notes.md"}]}


def names(call):
    return [schema["function"]["name"] for schema in call["tools"]]


def answer(call_id="submit-1"):
    return [tool_call_event("submit_answer", '{"content": "Done."}', call_id), completed_event()]


async def run_steps(run, steps):
    llm = ScriptedLLM(steps)
    executor = AgentExecutor(run, llm, StepTools(document_service=None))
    events = [event async for event in executor.execute()]
    return llm, events


def test_tiered_disclosure_ships_off():
    assert ToolSettings().disclosure == "full"


def test_a_full_run_shows_every_tool_and_has_no_load_tools():
    run = make_run()

    shown = {schema["function"]["name"] for schema in run.tool_runtime.schemas}

    assert "list_project_files" in shown
    assert "load_tools" not in shown


async def test_a_tiered_step_shows_the_core_tools_and_lists_the_rest():
    run = make_run(tiered_tools=True)

    llm, _ = await run_steps(run, [answer()])

    shown = set(names(llm.calls[0]))
    assert shown <= ALWAYS_SHOWN_TOOL_NAMES
    assert {"search_knowledge_messages", "submit_answer", "load_tools"} <= shown
    assert "list_project_files" not in shown
    system = llm.calls[0]["system"]
    assert "More tools. Call load_tools" in system
    assert "- list_project_files: List bounded metadata for files" in system
    # A listed tool's own instructions wait until it is loaded.
    assert "- search_knowledge_messages:" not in system


async def test_a_tiered_step_sends_far_fewer_schema_tokens():
    full_llm, _ = await run_steps(make_run(), [answer()])
    tiered_llm, _ = await run_steps(make_run(tiered_tools=True), [answer()])

    def size(call):
        return len(json.dumps(call["tools"])) + len(call["system"])

    assert size(tiered_llm.calls[0]) < size(full_llm.calls[0]) * 0.6


async def test_a_loaded_tool_shows_in_full_from_the_next_step():
    run = make_run(tiered_tools=True)

    llm, _ = await run_steps(run, [
        [tool_call_event("load_tools", '{"names": ["list_project_files", "no_such_tool"]}',
                         "load-1"), completed_event()],
        answer(),
    ])

    assert "list_project_files" not in names(llm.calls[0])
    assert "list_project_files" in names(llm.calls[1])
    assert run.loaded_tools == {"list_project_files"}
    # The agent is told which names were not tools it has.
    assert "no_such_tool" in llm.calls[1]["user"]


async def test_the_list_stays_the_same_after_a_load_so_the_prompt_start_is_reused():
    run = make_run(tiered_tools=True)
    callable_schemas = list(run.tool_runtime.schemas)
    shown = [s for s in callable_schemas if s["function"]["name"] in ALWAYS_SHOWN_TOOL_NAMES]
    loaded = shown + [TOOL_SCHEMAS_BY_NAME["list_project_files"]]

    before = tiered_runtime_instructions(callable_schemas, shown)
    after = tiered_runtime_instructions(callable_schemas, loaded)

    catalogue = before[before.index("More tools."):]
    assert catalogue in after


async def test_a_listed_tool_called_without_loading_runs_and_stays_shown():
    run = make_run(tiered_tools=True)

    llm, events = await run_steps(run, [
        [tool_call_event("list_project_files", "{}", "files-1"), completed_event()],
        # Spare answers: the run may want another step before it accepts one.
        answer("submit-1"), answer("submit-2"), answer("submit-3"),
    ])

    assert not any(
        "not allowed" in json.dumps(event["data"]) for event in events
        if event["event"] == "step_error"
    )
    assert run.loaded_tools == {"list_project_files"}
    assert "list_project_files" in names(llm.calls[1])


async def test_a_listed_tool_the_notebook_suggests_next_is_shown():
    # A live tiered run found two people, was told to call
    # get_entity_relationships, could not, and gave up.
    class EntityTools(StepTools):
        async def search_knowledge_entities(self, **_kwargs):
            return [{"id": 101, "canonical_name": "Ada", "type": "person", "aliases": []}]

    run = make_run(tiered_tools=True)
    llm = ScriptedLLM([
        [tool_call_event("search_knowledge_entities", '{"query": "Ada"}', "entities-1"),
         completed_event()],
        # Spare answers: the run may want another step before it accepts one.
        answer("submit-1"), answer("submit-2"), answer("submit-3"),
    ])

    [event async for event in AgentExecutor(run, llm, EntityTools(document_service=None)).execute()]

    assert "get_entity_relationships" not in names(llm.calls[0])
    assert "get_entity_relationships" in names(llm.calls[1])
    assert "get_entity_relationships" in run.loaded_tools


async def test_a_tool_the_run_does_not_have_cannot_be_loaded():
    run = make_run(tiered_tools=True, enabled_tools=["search_knowledge_messages"])

    result = await StepTools(
        agent_run=run, active_tool_schemas={s["function"]["name"]: s for s in run.tool_runtime.schemas},
    ).load_tools(["list_project_files", "search_knowledge_messages"])

    assert result == {"loaded": ["search_knowledge_messages"], "unavailable": ["list_project_files"]}
    assert run.loaded_tools == set()


def test_chosen_tools_still_get_load_tools_when_tiered():
    run = make_run(tiered_tools=True, enabled_tools=["search_knowledge_messages"])

    assert "load_tools" in {schema["function"]["name"] for schema in run.tool_runtime.schemas}


async def test_the_answer_step_is_not_tiered():
    run = make_run(tiered_tools=True)
    executor = AgentExecutor(run, ScriptedLLM([]), StepTools(document_service=None))
    from core.agent.executor import _AgentPhase

    assert executor._tool_schemas_for_phase(_AgentPhase.SYNTHESIZE) == (
        executor._callable_tool_schemas(_AgentPhase.SYNTHESIZE)
    )


async def test_a_full_run_replayed_tiered_shows_the_saving(monkeypatch):
    recorded = await capture_a_run(monkeypatch)

    report = await replay(
        recorded, model="recorded", tools="strict", count_tokens=words, tiered_tools=True,
    )

    assert report["tiered_tools"] is True
    assert report["replay"]["status"] == "answered"
    working = [step for step in report["steps"] if step["original_phase"] != "SYNTHESIZE"]
    assert working and all(
        step["replay_tool_count"] < step["original_tool_count"] for step in working
    )
    assert all(step["delta"] < 0 for step in working)


async def test_the_orchestrator_opens_tiered_runs_when_set(monkeypatch):
    from core.agent.orchestrator import AgentOrchestrator

    config = SimpleNamespace(developer_settings=SimpleNamespace(tools=ToolSettings(disclosure="tiered")))
    assert AgentOrchestrator._tiered_tools(config) is True
    assert AgentOrchestrator._tiered_tools(SimpleNamespace()) is False
