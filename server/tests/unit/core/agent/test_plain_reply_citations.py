from types import SimpleNamespace

import pytest

from core.agent.answer_citations import AnswerCitations
from core.agent.executor import AgentExecutor
from tests.unit.core.agent.test_executor_loop_contract import (
    ScriptedLLM,
    completed_event,
    make_run,
    tool_call_event,
)


def plain_reply(text):
    event = completed_event()
    event["data"] = {**event["data"], "content": text, "finish_reason": "stop"}
    return [{"event": "token", "data": {"content": text}}, event]


class CitingLLM(ScriptedLLM):
    def __init__(self, steps, reply=None, error=None):
        super().__init__(steps)
        self.reply, self.error = reply, error
        self.citation_calls = []

    # Recovery is a utility-model job: the service picks the model, its server
    # and thinking off.
    async def generate_utility(self, **kwargs):
        self.citation_calls.append(kwargs)
        if self.error is not None:
            raise self.error
        return kwargs["response_model"].model_validate(self.reply)


def run_with_evidence():
    run = make_run(user_query="What does a.md say about alpha?")
    admission = run.accumulate_tool_result(
        "search_project_documents",
        {"data": [{"document_id": "doc-a", "content": "Alpha is first.",
                   "document_name": "a.md"}]},
    )
    run.note_admitted_call("search_project_documents", "call-1", {}, admission)
    run.new_evidence_gathered = False
    run.working_memory = "- [BR1] The user tends to: wants short answers"
    run.brain_items_shown = ["item-1"]
    run.brain_handles = {"BR1": "item-1"}
    return run, admission


async def finish(executor):
    return [event async for event in executor._execute_run()][-1]


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_plain_reply_keeps_its_text_and_gets_its_citations_named():
    run, admission = run_with_evidence()
    llm = CitingLLM([plain_reply("Alpha is first.")], reply={
        "cited_references": ["D1", "BR1", "ZZ9"], "question_type": "project_files",
    })

    response = await finish(AgentExecutor(run, llm, SimpleNamespace(document_service=None)))

    assert response["event"] == "response"
    assert response["data"]["content"] == "Alpha is first."
    assert len(llm.citation_calls) == 1
    call = llm.citation_calls[0]
    assert call["response_model"] is AnswerCitations
    assert "model" not in call and "reasoning" not in call
    assert "[BR1]" in call["user"] and "RUN NOTEBOOK" in call["user"]
    assert "ANSWER:\nAlpha is first." in call["user"]
    # Unknown labels are dropped; the rest count as submit_answer's would.
    assert run.cited_references == (admission.references[0],)
    assert run.brain_items_used == ("item-1",)
    assert run.question_type == "project_files"


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_failed_citation_call_still_sends_the_answer_uncited():
    run, _ = run_with_evidence()
    llm = CitingLLM([plain_reply("Alpha is first.")], error=RuntimeError("down"))

    response = await finish(AgentExecutor(run, llm, SimpleNamespace(document_service=None)))

    assert response["data"]["content"] == "Alpha is first."
    assert len(llm.citation_calls) == 1
    assert run.cited_references == ()
    assert run.brain_items_used == ()


@pytest.mark.unit
@pytest.mark.no_network
async def test_nothing_to_cite_means_no_citation_call():
    run = make_run(user_query="Thanks!")
    llm = CitingLLM([plain_reply("You're welcome.")], reply={})

    response = await finish(AgentExecutor(run, llm, SimpleNamespace(document_service=None)))

    assert response["data"]["content"] == "You're welcome."
    assert llm.citation_calls == []


@pytest.mark.unit
@pytest.mark.no_network
async def test_an_answer_through_submit_answer_needs_no_citation_call():
    run, admission = run_with_evidence()
    llm = CitingLLM([[
        tool_call_event(
            "submit_answer", '{"content": "Alpha is first.", "cited_references": ["D1"]}',
            "submit-1",
        ),
        completed_event(),
    ]], reply={"cited_references": ["BR1"]})

    await finish(AgentExecutor(run, llm, SimpleNamespace(document_service=None)))

    assert llm.citation_calls == []
    assert run.cited_references == (admission.references[0],)
    assert run.brain_items_used == ()
