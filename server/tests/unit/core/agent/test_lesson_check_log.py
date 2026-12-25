from types import SimpleNamespace

import pytest
from loguru import logger

from core.agent.executor import AgentExecutor
from tests.unit.core.agent.test_executor_loop_contract import (
    ScriptedLLM,
    completed_event,
    make_run,
    tool_call_event,
)

EPISODE = {
    "data": {
        "resolution": "exact",
        "results": [{
            "entity_name": "Ada",
            "episodes": [{
                "episode_id": "a3f91c84-1111-4444-8888-111111111111",
                "summary": "The launch moved to 14 March.",
                "first_message_at": "2026-01-01T10:00:00+00:00",
                "last_message_at": "2026-01-02T11:00:00+00:00",
            }],
        }],
    }
}
MESSAGE = {"data": [{"id": "message-1", "message": "The launch is on 12 March."}]}


def run_with(lesson=True):
    run = make_run(user_query="When is the launch date?")
    for tool, result in (("search_episodes", EPISODE), ("search_knowledge_messages", MESSAGE)):
        admission = run.accumulate_tool_result(tool, result)
        run.note_admitted_call(tool, f"call-{tool}", {}, admission)
    run.new_evidence_gathered = False
    if lesson:
        run.working_memory = "- [BR1] Dates: wrong before; read the source message."
        run.brain_items_shown = ["dates"]
        run.brain_handles = {"BR1": "dates"}
        run.brain_lesson_handles = ["BR1"]
    return run


async def answer(run, cited):
    llm = ScriptedLLM([[
        tool_call_event(
            "submit_answer",
            '{"content": "The launch is on 12 March.", "cited_references": '
            + str(cited).replace("'", '"') + "}",
            "submit-1",
        ),
        completed_event(),
    ]])
    logged = []
    sink = logger.add(lambda message: logged.append(str(message)), level="INFO")
    try:
        events = [
            event async for event in
            AgentExecutor(run, llm, SimpleNamespace(document_service=None))._execute_run()
        ]
    finally:
        logger.remove(sink)
    assert events[-1]["event"] == "response"
    return [line for line in logged if "Brain lesson check" in line]


@pytest.mark.unit
@pytest.mark.no_network
async def test_an_answer_resting_on_a_summary_is_logged_as_not_meeting_the_lesson():
    run = run_with()
    lines = await answer(run, ["ep_a3f91c"])

    # The Episode was cited; it is a summary, not a primary source.
    assert [ref.split(":", 1)[0] for ref in run.cited_references] == ["episode"]
    assert len(lines) == 1
    assert "lessons=BR1 cited_lessons=none primary_sources=0 met=no plain=no" in lines[0]
    assert "model=" in lines[0]


@pytest.mark.unit
@pytest.mark.no_network
async def test_an_answer_citing_the_message_meets_the_lesson():
    run = run_with()
    lines = await answer(run, ["ep_a3f91c", "M1", "BR1"])

    assert [ref.split(":", 1)[0] for ref in run.cited_references] == ["episode", "message"]
    assert len(lines) == 1
    assert "lessons=BR1 cited_lessons=BR1 primary_sources=1 met=yes" in lines[0]


@pytest.mark.unit
@pytest.mark.no_network
async def test_no_lesson_shown_means_no_check():
    assert await answer(run_with(lesson=False), ["ep_a3f91c"]) == []
