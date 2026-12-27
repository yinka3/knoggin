from types import SimpleNamespace

import pytest
from loguru import logger

from common.schema.agent.settings import AgentLimitSettings
from core.agent.executor import AgentExecutor
from core.agent.run import AgentRunLimits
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


def run_with(lesson=True, limits=None):
    run = make_run(user_query="When is the launch date?", limits=limits)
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


ENFORCED = ("architect",)


def submit(cited, content="The launch is on 12 March.", call_id="submit-1"):
    return [
        tool_call_event(
            "submit_answer",
            '{"content": "' + content + '", "cited_references": '
            + str(cited).replace("'", '"') + "}",
            call_id,
        ),
        completed_event(),
    ]


def enforced_run(enforce=ENFORCED, max_attempts=3, lesson=True):
    run = run_with(lesson=lesson, limits=AgentRunLimits(
        max_attempts=max_attempts, max_calls=4, lesson_enforcement=enforce
    ))
    if lesson:
        run.brain_lessons = {"BR1": "Dates: wrong before; read the source message."}
    return run


async def execute(run, steps):
    llm = ScriptedLLM(steps)
    logged = []
    sink = logger.add(lambda message: logged.append(str(message)), level="INFO")
    try:
        events = [
            event async for event in
            AgentExecutor(run, llm, SimpleNamespace(document_service=None))._execute_run()
        ]
    finally:
        logger.remove(sink)
    return events, llm, [line for line in logged if "Brain lesson check" in line]


@pytest.mark.unit
@pytest.mark.no_network
async def test_an_answer_ignoring_the_lesson_is_turned_back_once():
    run = enforced_run()
    events, llm, lines = await execute(run, [
        submit(["ep_a3f91c"], "The launch is on 14 March."),
        submit(["M1", "BR1"], "The launch is on 12 March.", "submit-2"),
    ])

    assert len(llm.calls) == 2
    retry_prompt = llm.calls[1]["user"]
    assert "Answer not accepted yet" in retry_prompt
    assert "[BR1] Dates: wrong before; read the source message." in retry_prompt
    assert "search_knowledge_messages" in retry_prompt
    assert events[-1]["event"] == "response"
    assert "12 March" in events[-1]["data"]["content"]
    assert len(lines) == 1
    assert "met=yes plain=no turned_back=yes" in lines[0]


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_second_answer_without_a_source_goes_through():
    run = enforced_run()
    events, llm, lines = await execute(run, [
        submit(["ep_a3f91c"], "The launch is on 14 March."),
        submit(["ep_a3f91c"], "Still 14 March.", "submit-2"),
    ])

    assert len(llm.calls) == 2
    assert events[-1]["event"] == "response"
    assert "Still 14 March" in events[-1]["data"]["content"]
    assert "met=no plain=no turned_back=yes" in lines[0]


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("enforce", "cited", "lesson", "max_attempts"),
    [
        (("another-model",), ["ep_a3f91c"], True, 3),  # model not on the list
        (ENFORCED, ["M1"], True, 3),  # the answer cites the message
        (ENFORCED, ["ep_a3f91c"], False, 3),  # no lesson shown
        (ENFORCED, ["ep_a3f91c"], True, 1),  # no step left to read with
    ],
)
async def test_an_answer_is_accepted_when_the_check_does_not_apply(
    enforce, cited, lesson, max_attempts
):
    run = enforced_run(enforce, max_attempts=max_attempts, lesson=lesson)
    events, llm, lines = await execute(run, [submit(cited)])

    assert len(llm.calls) == 1
    assert events[-1]["event"] == "response"
    assert all("turned_back=no" in line for line in lines)


@pytest.mark.unit
@pytest.mark.no_network
async def test_the_turned_back_answer_stands_if_the_run_ends_before_another():
    run = enforced_run(max_attempts=2)
    events, llm, _ = await execute(run, [
        submit(["ep_a3f91c"], "The launch is on 14 March."),
        [{"event": "step_error", "data": {"kind": "provider", "message": "retry"}}],
    ])

    assert len(llm.calls) == 2
    assert events[-1]["event"] == "response"
    assert "14 March" in events[-1]["data"]["content"]


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("setting", "model", "enforced"),
    [
        ("off", "qwen/qwen3.8-27b", False),
        ("all", "anthropic/claude-haiku-5.5", True),
        ([" qwen/qwen3.8-27b "], "qwen/qwen3.8-27b", True),
        (["qwen/qwen3.8-27b"], "qwen/qwen4-35b-a3b", False),
    ],
)
def test_lesson_enforcement_setting(setting, model, enforced):
    settings = AgentLimitSettings(lesson_enforcement=setting)
    assert AgentRunLimits.from_settings(settings).enforces_lessons(model) is enforced


@pytest.mark.unit
@pytest.mark.no_network
def test_lesson_enforcement_rejects_blank_model_names():
    with pytest.raises(ValueError):
        AgentLimitSettings(lesson_enforcement=["  "])


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_fallback_answer_is_logged_and_recorded_in_the_brain():
    run = run_with()
    llm = ScriptedLLM([])

    async def summary(**_kwargs):
        return "The launch is on 12 March."

    async def recovered(**_kwargs):
        return SimpleNamespace(cited_references=["M1", "BR1"], question_type="fact")

    llm.generate_text = summary
    llm.generate_structured = recovered
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    recorded = []

    async def record():
        recorded.append(tuple(run.brain_items_used))

    executor._record_brain_outcome = record
    logged = []
    sink = logger.add(lambda message: logged.append(str(message)), level="INFO")
    try:
        event = await executor._fallback()
    finally:
        logger.remove(sink)

    assert event["data"]["fallback"] is True
    assert [ref.split(":", 1)[0] for ref in run.cited_references] == ["message"]
    assert recorded == [("dates",)]
    lines = [line for line in logged if "Brain lesson check" in line]
    assert len(lines) == 1
    assert "met=yes plain=no turned_back=no fallback=yes" in lines[0]


def plain_reply(text):
    return [
        {"event": "token", "data": {"content": text}},
        {"event": "step_completed", "data": {"content": text, "finish_reason": "stop",
                                             "usage": {}}},
    ]


def recovering(llm, *cited_lists):
    """Citation recovery for plain replies names these, one list per call."""

    replies = list(cited_lists)
    calls = []

    async def recovered(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(cited_references=replies.pop(0), question_type="fact")

    llm.generate_structured = recovered
    return calls


async def execute_with(run, llm):
    logged = []
    sink = logger.add(lambda message: logged.append(str(message)), level="INFO")
    try:
        events = [
            event async for event in
            AgentExecutor(run, llm, SimpleNamespace(document_service=None))._execute_run()
        ]
    finally:
        logger.remove(sink)
    return events, [line for line in logged if "Brain lesson check" in line]


def streamed(events):
    return "".join(e["data"]["content"] for e in events if e["event"] == "token")


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_held_plain_reply_ignoring_the_lesson_is_turned_back_unseen():
    run = enforced_run()
    llm = ScriptedLLM([
        plain_reply("The launch is on 14 March."),
        submit(["M1", "BR1"], "The launch is on 12 March.", "submit-2"),
    ])
    recoveries = recovering(llm, ["ep_a3f91c"])

    events, lines = await execute_with(run, llm)

    # The rejected reply never reached the user.
    assert "14 March" not in streamed(events)
    assert len(llm.calls) == 2
    assert "Answer not accepted yet" in llm.calls[1]["user"]
    assert events[-1]["event"] == "response"
    assert "12 March" in events[-1]["data"]["content"]
    assert len(recoveries) == 1
    assert "met=yes plain=no turned_back=yes" in lines[0]


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize("enforce", [ENFORCED, ("another-model",)])
async def test_a_plain_reply_citing_the_message_streams_and_is_recovered_once(enforce):
    run = enforced_run(enforce)
    llm = ScriptedLLM([plain_reply("The launch is on 12 March.")])
    recoveries = recovering(llm, ["M1", "BR1"])

    events, lines = await execute_with(run, llm)

    assert streamed(events) == "The launch is on 12 March."
    assert len(llm.calls) == 1
    assert events[-1]["event"] == "response"
    # Held or not, one recovery names its sources.
    assert len(recoveries) == 1
    assert [ref.split(":", 1)[0] for ref in run.cited_references] == ["message"]
    assert "met=yes plain=yes turned_back=no" in lines[0]


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_second_held_plain_reply_goes_through():
    run = enforced_run()
    llm = ScriptedLLM([
        plain_reply("The launch is on 14 March."),
        plain_reply("Still 14 March."),
    ])
    recoveries = recovering(llm, ["ep_a3f91c"], ["ep_a3f91c"])

    events, lines = await execute_with(run, llm)

    # Once turned back, the next reply streams as it comes.
    assert streamed(events) == "Still 14 March."
    assert events[-1]["data"]["content"] == "Still 14 March."
    assert len(recoveries) == 2
    assert "met=no plain=yes turned_back=yes" in lines[0]


@pytest.mark.unit
@pytest.mark.no_network
async def test_text_before_a_tool_call_is_released_when_held():
    run = enforced_run()
    llm = ScriptedLLM([[
        {"event": "token", "data": {"content": "Checking the message. "}},
        *submit(["M1"]),
    ]])

    events, _ = await execute_with(run, llm)

    assert streamed(events) == "Checking the message. "
    assert events[-1]["event"] == "response"


@pytest.mark.unit
@pytest.mark.no_network
async def test_an_answer_citing_nothing_has_its_citations_recovered():
    run = run_with()
    llm = ScriptedLLM([submit([])])
    recoveries = recovering(llm, ["M1", "BR1"])

    events, lines = await execute_with(run, llm)

    assert events[-1]["event"] == "response"
    assert len(recoveries) == 1
    assert [ref.split(":", 1)[0] for ref in run.cited_references] == ["message"]
    assert list(run.brain_items_used) == ["dates"]
    assert "met=yes plain=no turned_back=no fallback=no recovered=yes" in lines[0]


@pytest.mark.unit
@pytest.mark.no_network
async def test_an_answer_citing_something_is_not_recovered():
    run = run_with()
    llm = ScriptedLLM([submit(["ep_a3f91c"])])
    recoveries = recovering(llm)

    _, lines = await execute_with(run, llm)

    assert recoveries == []
    assert "recovered=no" in lines[0]


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(("recovered", "turned_back"), [(["M1"], False), (["ep_a3f91c"], True)])
async def test_an_enforced_answer_citing_nothing_is_judged_on_what_it_relied_on(
    recovered, turned_back
):
    run = enforced_run()
    steps = [submit([], "The launch is on 12 March.")]
    if turned_back:
        steps.append(submit(["M1"], "The launch is on 12 March.", "submit-2"))
    llm = ScriptedLLM(steps)
    recoveries = recovering(llm, recovered)

    events, lines = await execute_with(run, llm)

    # Recovered before the check, and not again when it is accepted.
    assert len(recoveries) == 1
    assert len(llm.calls) == (2 if turned_back else 1)
    assert events[-1]["event"] == "response"
    assert f"turned_back={'yes' if turned_back else 'no'}" in lines[0]
