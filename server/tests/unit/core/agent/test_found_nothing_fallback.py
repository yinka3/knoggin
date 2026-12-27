import json
from types import SimpleNamespace

import pytest

from core.agent.executor import AgentExecutor, found_nothing_message
from tests.unit.core.agent.test_executor_loop_contract import ScriptedLLM, make_run


def calls(*pairs):
    return {(name, json.dumps(args, sort_keys=True)) for name, args in pairs}


@pytest.mark.unit
@pytest.mark.no_network
def test_the_message_names_each_place_searched_and_its_terms():
    message = found_nothing_message(calls(
        ("search_project_documents", {"query": "lease deposit"}),
        ("search_knowledge_messages", {"query": "Lisbon flat"}),
        ("search_knowledge_messages", {"query": "apartment in Lisbon"}),
        ("load_project_topic_context", {"topics": ["move", "housing"]}),
    ))

    assert message == (
        'I couldn\'t find anything on this. I searched your messages for '
        '"Lisbon flat" and "apartment in Lisbon", the project\'s documents for '
        '"lease deposit" and the project\'s Context for "move, housing", and '
        "nothing relevant came up. Is it under another name, or is there "
        "somewhere else I should look?"
    )


@pytest.mark.unit
@pytest.mark.no_network
def test_long_terms_are_cut_and_a_search_without_terms_names_only_the_place():
    message = found_nothing_message(calls(
        ("search_episodes", {"query": "x" * 80}),
        ("read_recent_episodes", {"limit": 5}),
    ))

    assert f'past conversations for "{"x" * 60}..."' in message
    assert "and recent conversations, and nothing relevant came up" in message


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize("made", [set(), calls(("list_background_tasks", {}))])
def test_a_run_that_searched_nothing_says_it_ran_out_of_steps(made):
    assert found_nothing_message(made) == (
        "I couldn't get to an answer: I ran out of steps before I found anything "
        "to go on. Could you ask again, perhaps with a name or a place to look?"
    )


@pytest.mark.unit
@pytest.mark.no_network
async def test_the_fallback_with_no_evidence_tells_the_user_what_it_searched():
    run = make_run()
    run.record_tool_call("search_knowledge_messages", {"query": "Lisbon flat"})
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))

    event = await executor._fallback()

    assert event["event"] == "clarification"
    assert event["data"]["fallback"] is True
    assert event["data"]["question"].startswith(
        'I couldn\'t find anything on this. I searched your messages for "Lisbon flat"'
    )
