from types import SimpleNamespace

import pytest

from core.agent.executor import AgentExecutor
from tests.unit.core.agent.test_executor_loop_contract import (
    ScriptedLLM,
    completed_event,
    make_run,
    tool_call_event,
)


def clarify(question, call_id="clarify-1"):
    return [
        tool_call_event("request_clarification", '{"question": "' + question + '"}', call_id),
        completed_event(),
    ]


def submit(content, call_id="submit-1"):
    return [
        tool_call_event("submit_answer", '{"content": "' + content + '"}', call_id),
        completed_event(),
    ]


async def execute(steps):
    llm = ScriptedLLM(steps)
    executor = AgentExecutor(make_run(), llm, SimpleNamespace(document_service=None))
    events = [event async for event in executor._execute_run()]
    return events, llm


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_clarification_that_asks_nothing_is_turned_back():
    events, llm = await execute([
        clarify("I want to verify the date first. Let me check the original message."),
        submit("The review is on 3 March."),
    ])

    assert len(llm.calls) == 2
    assert "Not sent: request_clarification asks the user a question" in llm.calls[1]["user"]
    assert events[-1]["event"] == "response"


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_second_clarification_without_a_question_is_sent():
    events, llm = await execute([
        clarify("placeholder"),
        clarify("Please name the project.", "clarify-2"),
    ])

    assert len(llm.calls) == 2
    assert events[-1]["event"] == "clarification"
    assert events[-1]["data"]["question"] == "Please name the project."


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_real_question_is_sent_at_once():
    events, llm = await execute([clarify("Which project do you mean?")])

    assert len(llm.calls) == 1
    assert events[-1]["event"] == "clarification"
