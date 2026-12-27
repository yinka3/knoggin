import json
from types import SimpleNamespace

import pytest

from core.agent.executor import AgentExecutor
from core.agent.reply_scaffolding import strip_reply_scaffolding
from tests.unit.core.agent.test_executor_loop_contract import (
    ScriptedLLM,
    completed_event,
    make_run,
    tool_call_event,
)

# Plain replies measured from Gemma 4 31B.
PLAN_AND_ANSWER = (
    "<execution_phase>\nPLAN: I will check the Project Context to see if the date "
    "for the beta review meeting with the pilot group is already listed.\n"
    "</execution_phase>\n<synthesize>\nThe beta review meeting with the pilot group "
    "is on 3 March.\n\nCited References: C1, BR3\n</synthesize>"
)
CITATION_LIST = (
    "The beta review meeting with the pilot group is on 3 March.\n\n"
    "<cited_references>\nC1, BR3\n</cited_references>"
)
WRITTEN_TOOL_CALL = (
    "<execution_phase>\nPLAN: I will search the `api-decisions.md` document for "
    "mentions of \"rate limit\".\n</execution_phase>\n\n<tool_use>\n"
    '<call:search_project_documents{query:<|"|>rate limit<|"|>,'
    'relative_path:<|"|>api-decisions.md<|"|>}>\n</call>\n</tool_use>'
)
UNCLOSED_THOUGHT = (
    "<execution_phase>\nPLAN\n</execution_phase>\n\n<thought\nThe Project Context "
    "states the cache limit. I will read the source messages.\n</thought>\n\n"
    '<tool_call>\nsearch_episodes{query:<|"|>map tiles offline use<|"|>}\n</tool_call>'
)
WRITTEN_SUBMIT = (
    "<submit_answer>\n<content>\nThe Ashby county survey team is in the pilot; they "
    "reported that map tiles are slow on 3G.\n</content>\n\n<question_type>\n"
    "project_files\n</question_type>\n</submit_answer>"
)
WRITTEN_SUBMIT_ATTRIBUTE = (
    "<execution_phase>\nSYNTHESIZE: nothing found.\n</execution_phase><code><tool_use>\n"
    '<submit_answer content="The API notes do not mention rate limits." '
    'cited_references={}&question_type="project_files"/>\n</tool_use>\n</code>'
)

# Measured from Gemma 4 26B: a call in special-token form, never closed.
TOKEN_CALL = "<|tool_call>call:list_project_files{}"
TOKEN_CALL_AFTER_ANSWER = (
    "The lease deposit is two months' rent.\n"
    '<|tool_call>call:search_project_documents{query:<|"|>deposit<|"|>}<tool_call|>'
)


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("reply", "answer"),
    [
        (PLAN_AND_ANSWER, "The beta review meeting with the pilot group is on 3 March."),
        (CITATION_LIST, "The beta review meeting with the pilot group is on 3 March."),
        (WRITTEN_TOOL_CALL, ""),
        (UNCLOSED_THOUGHT, ""),
        (WRITTEN_SUBMIT, "The Ashby county survey team is in the pilot; they reported "
                         "that map tiles are slow on 3G."),
        (WRITTEN_SUBMIT_ATTRIBUTE, "The API notes do not mention rate limits."),
        (TOKEN_CALL, ""),
        (TOKEN_CALL_AFTER_ANSWER, "The lease deposit is two months' rent."),
        ("The launch is on **12 March**.", "The launch is on **12 March**."),
        ("Wrap it in a <div> and a <span>.", "Wrap it in a <div> and a <span>."),
    ],
)
def test_strip_reply_scaffolding(reply, answer):
    assert strip_reply_scaffolding(reply) == answer


def plain(text):
    return [{
        "event": "step_completed",
        "data": {"content": text, "finish_reason": "stop", "usage": {}},
    }]


async def execute(steps):
    llm = ScriptedLLM(steps)
    executor = AgentExecutor(make_run(), llm, SimpleNamespace(document_service=None))
    return [event async for event in executor._execute_run()], llm


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_plain_reply_keeps_only_its_answer():
    events, _ = await execute([plain(PLAN_AND_ANSWER)])

    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["content"] == (
        "The beta review meeting with the pilot group is on 3 March."
    )


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_tool_call_written_as_text_is_not_taken_as_the_answer():
    events, llm = await execute([
        plain(WRITTEN_TOOL_CALL),
        [
            tool_call_event(
                "submit_answer",
                json.dumps({"content": "The notes do not mention rate limits."}),
                "submit-1",
            ),
            completed_event(),
        ],
    ])

    assert len(llm.calls) == 2
    assert "wrote a plan or a tool call as text" in llm.calls[1]["user"]
    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["content"] == "The notes do not mention rate limits."
