import json
from types import SimpleNamespace

import pytest

from common.schema.jev import (
    ChoiceAnswer,
    JevPolicy,
    JevResponse,
    JevResult,
    JevUsage,
)
from core.agent.executor import AgentExecutor
from core.agent.notebook_renderer import record_handles, render_notebook
from core.agent.notebook_visibility import NotebookVisibility
from core.agent.orchestrator import AgentOrchestrator
from core.agent.run import AgentRunLimits
from core.agent.tools.registry import Tools
from tests.unit.core.agent.test_executor_loop_contract import (
    RecordingCapture,
    ScriptedLLM,
    completed_event,
    make_run,
    tool_call_event,
)

LONG_TEXT = "The quarterly report says revenue rose. " * 40


class FakeJev:
    """Answers every visibility question with a scripted level per handle."""

    def __init__(self, choices=None, *, confidence=0.9, outcome="available"):
        self.choices = choices or {}
        self.confidence = confidence
        self.outcome = outcome
        self.requests = []

    async def evaluate(self, *, state, questions, capability, policy, work_budget):
        assert capability == "visibility"
        assert work_budget.take()
        self.requests.append({"state": state, "questions": questions})
        if self.outcome != "available":
            return JevResult(outcome="unavailable", reason=self.outcome)
        answers = {}
        for handle in questions:
            choice = self.choices.get(handle, "long")
            answers[handle] = ChoiceAnswer(
                type="choice", choice=choice,
                probabilities={choice: self.confidence}, confidence=self.confidence,
            )
        return JevResult(
            outcome="available",
            response=JevResponse(
                model="jev", answers=answers, usage=JevUsage(input_tokens=1, output_tokens=1),
            ),
        )


def policy(**updates):
    return JevPolicy(visibility_mode="active", **updates)


def run_with_messages(count=3, *, notebook_visibility=True, **kwargs):
    run = make_run(
        limits=AgentRunLimits(max_attempts=6, max_calls=10),
        notebook_visibility=notebook_visibility, **kwargs,
    )
    run.accumulate_tool_result("search_knowledge_messages", {"data": [
        {"id": f"message-{number}", "message": f"Message {number}. {LONG_TEXT}", "score": 0.9}
        for number in range(1, count + 1)
    ]})
    return run


def references(run):
    return [reference for reference, _ in run.notebook.section_records("messages")]


async def visibility_for(run, jev, *, phase="EXECUTE", intent="", **policy_updates):
    visibility = NotebookVisibility(jev, policy(**policy_updates))
    return visibility, await visibility.levels_for_step(run, phase=phase, intent=intent)


# --- the scorer --------------------------------------------------------------


async def test_records_a_tool_just_returned_show_as_usual_then_take_their_level():
    run = run_with_messages()
    jev = FakeJev({"M1": "hide", "M2": "short", "M3": "full"})
    visibility = NotebookVisibility(jev, policy())
    first, second, third = references(run)

    fresh_step = await visibility.levels_for_step(run, phase="EXECUTE", intent="")
    later_step = await visibility.levels_for_step(run, phase="EXECUTE", intent="")

    assert fresh_step.levels == {first: "long", second: "long", third: "full"}
    assert later_step.levels == {first: "hide", second: "short", third: "full"}
    # Judged once: the second step asked nothing.
    assert len(jev.requests) == 1
    assert later_step.report["jev_calls"] == 0
    assert later_step.report["handles"] == {first: "M1", second: "M2", third: "M3"}
    assert later_step.report["record_tokens_shown"] < later_step.report["record_tokens_usual"]


async def test_jev_sees_one_short_line_per_record_never_its_text():
    run = run_with_messages(2, user_query="How did revenue change?")
    jev = FakeJev()

    await visibility_for(run, jev, intent="search_knowledge_messages {\"query\": \"revenue\"}")

    state = jev.requests[0]["state"]
    assert state["question"] == "How did revenue change?"
    assert "revenue" in state["last_intent"]
    assert [record["handle"] for record in state["records"]] == ["M1", "M2"]
    assert all(len(record["preview"]) <= 200 for record in state["records"])
    assert LONG_TEXT not in json.dumps(state)
    assert set(jev.requests[0]["questions"]) == {"M1", "M2"}


async def test_cited_reopened_summarized_and_found_records_are_never_hidden():
    run = run_with_messages(4)
    run.take_fresh_references()
    first, second, third, fourth = references(run)
    run.cited_references = (first,)
    run.reopened_references.add(second)
    run.notebook.summary.references = [third]
    run.findings.append({"sources": [{"reference": "M4"}]})
    jev = FakeJev({handle: "hide" for handle in ("M1", "M2", "M3", "M4")})

    _, step = await visibility_for(run, jev)

    assert set(step.levels.values()) == {"long"}


async def test_an_unconfident_or_missing_answer_shows_the_record_as_usual():
    run = run_with_messages(2)
    run.take_fresh_references()

    _, unconfident = await visibility_for(run, FakeJev({"M1": "hide"}, confidence=0.5))
    assert set(unconfident.levels.values()) == {"long"}
    assert unconfident.report["decisions"][0]["source"] == "unconfident"


async def test_when_jev_is_unavailable_records_show_as_usual_and_are_not_asked_again():
    run = run_with_messages(2)
    run.take_fresh_references()
    jev = FakeJev(outcome="deadline_exceeded")
    visibility = NotebookVisibility(jev, policy())

    first = await visibility.levels_for_step(run, phase="EXECUTE", intent="")
    second = await visibility.levels_for_step(run, phase="EXECUTE", intent="")

    assert set(first.levels.values()) == set(second.levels.values()) == {"long"}
    assert first.report["decisions"][0]["source"] == "unavailable:deadline_exceeded"
    assert len(jev.requests) == 1


async def test_the_answer_writing_step_cannot_reopen_so_never_hides_or_shortens():
    run = run_with_messages(3)
    run.take_fresh_references()
    jev = FakeJev({"M1": "hide", "M2": "short", "M3": "full"})

    _, step = await visibility_for(run, jev, phase="SYNTHESIZE")

    assert list(step.levels.values()) == ["long", "long", "full"]


async def test_a_planning_step_is_not_scored():
    run = run_with_messages(1)
    jev = FakeJev({"M1": "hide"})

    _, step = await visibility_for(run, jev, phase="PLAN")

    assert step.levels == {} and jev.requests == []


async def test_a_changed_question_asks_again_for_every_record():
    run = run_with_messages(2)
    jev = FakeJev()
    visibility = NotebookVisibility(jev, policy())
    await visibility.levels_for_step(run, phase="EXECUTE", intent="")

    run.user_query += "\n\n**User instruction during this run:** Only 2024."
    step = await visibility.levels_for_step(run, phase="EXECUTE", intent="")

    assert len(jev.requests) == 2
    assert step.report["rescored"] is True
    assert set(jev.requests[1]["questions"]) == {"M1", "M2"}


async def test_records_are_asked_in_batches_the_policy_allows():
    run = run_with_messages(5)
    jev = FakeJev()

    await visibility_for(run, jev, max_questions_per_request=2)

    assert [len(request["questions"]) for request in jev.requests] == [2, 2, 1]


async def test_the_run_budget_bounds_jev_calls_and_the_rest_show_as_usual():
    run = run_with_messages(5)
    run.take_fresh_references()
    jev = FakeJev({f"M{number}": "hide" for number in range(1, 6)})
    visibility = NotebookVisibility(
        jev, policy(max_questions_per_request=2, visibility_max_calls_per_run=1),
    )

    step = await visibility.levels_for_step(run, phase="EXECUTE", intent="")
    again = await visibility.levels_for_step(run, phase="EXECUTE", intent="")

    assert len(jev.requests) == 1
    assert list(step.levels.values()) == ["hide", "hide", "long", "long", "long"]
    assert again.levels == step.levels
    assert visibility.summary(run)["jev_calls"] == 1


async def test_the_summary_counts_brief_records_the_agent_reopened():
    run = run_with_messages(2)
    run.take_fresh_references()
    first, _ = references(run)
    visibility, _ = await visibility_for(run, FakeJev({"M1": "hide", "M2": "short"}))

    run.reopened_references.add(first)

    assert visibility.summary(run) == {
        "jev_calls": 1, "records_shown_briefly": 2,
        "reopened_after_brief": 1, "reopened": 1,
    }


# --- rendering ---------------------------------------------------------------


def test_levels_change_only_the_rendering_and_keep_every_handle():
    run = run_with_messages(4)
    first, second, third, fourth = references(run)
    before = run.notebook.fingerprint()

    text = render_notebook(run.notebook, visibility={
        first: "hide", second: "short", third: "long", fourth: "full",
    })

    assert run.notebook.fingerprint() == before
    assert (
        "Shown briefly for this question: hidden M1; shortened M2. "
        "Call show_notebook_records with their handles to see them in full."
    ) in text
    assert "- M1:" not in text
    m2 = next(line for line in text.splitlines() if line.startswith("- M2:"))
    assert m2.endswith("…[shortened]") and len(m2) < 200
    # The others keep their handles and their text.
    assert "- M3: Message 3." in text and "- M4: Message 4." in text
    assert render_notebook(run.notebook) == render_notebook(run.notebook, visibility={})


def test_full_lifts_the_display_clip_up_to_twice_the_limit():
    run = make_run(limits=AgentRunLimits(max_attempts=3, max_calls=4, max_passage_chars=500))
    run.accumulate_tool_result("search_knowledge_messages", {"data": [
        {"id": "message-1", "message": "x" * 2_000, "score": 0.9},
    ]})
    (reference,) = references(run)

    usual = render_notebook(run.notebook)
    full = render_notebook(run.notebook, visibility={reference: "full"})

    assert usual.count("x") == 499
    assert full.count("x") == 999


def test_graph_records_always_show_whatever_level_they_are_given():
    run = make_run()
    run.accumulate_tool_result("search_knowledge_entities", {"data": [
        {"id": 7, "canonical_name": "Ada Lovelace", "type": "person"},
    ]})
    handles = record_handles(run.notebook)
    (entity,) = handles

    text = render_notebook(run.notebook, visibility={entity: "hide"})

    assert "Ada Lovelace" in text
    assert "Shown briefly" not in text


# --- reopening ---------------------------------------------------------------


async def test_show_notebook_records_reopens_by_handle_and_names_unknown_ones():
    run = run_with_messages(2)
    first, _ = references(run)
    tools = Tools.__new__(Tools)
    tools.run_notebook = run.notebook
    tools.agent_run = run

    result = await tools.show_notebook_records(["M1", "Z9"])

    assert result == {"shown": ["M1"], "unknown": ["Z9"]}
    assert run.reopened_references == {first}


def tool_names(run):
    return {schema["function"]["name"] for schema in run.tool_runtime.schemas}


def test_the_reopen_tool_exists_only_in_runs_with_visibility():
    from core.agent.run import AgentRun

    plain = make_run()
    assert "show_notebook_records" not in tool_names(plain)

    base = dict(
        user_name="ada", project_id="project-1", session_id="session-1",
        user_query="q", agent=plain.agent, limits=plain.limits,
    )
    on = AgentRun.open(**base, notebook_visibility=True)
    chosen = AgentRun.open(
        **base, notebook_visibility=True, enabled_tools=["search_knowledge_messages"],
    )

    assert "show_notebook_records" in tool_names(on)
    # A hidden record stays reachable even with a chosen tool list.
    assert "show_notebook_records" in tool_names(chosen)


# --- the executor ------------------------------------------------------------


async def test_a_run_with_visibility_renders_levels_and_records_each_decision(monkeypatch):
    llm = ScriptedLLM([
        [tool_call_event("search_knowledge_messages", '{"query": "revenue"}', "s-1"),
         completed_event()],
        [tool_call_event("search_knowledge_messages", '{"query": "costs"}', "s-2"),
         completed_event()],
        [tool_call_event("submit_answer", '{"content": "Draft."}', "a-1"), completed_event()],
        [tool_call_event("submit_answer", '{"content": "Done."}', "a-2"), completed_event()],
    ])
    run = make_run(
        limits=AgentRunLimits(max_attempts=6, max_calls=6), notebook_visibility=True,
    )
    jev = FakeJev({"M1": "hide"})
    capture = RecordingCapture()
    executor = AgentExecutor(
        run, llm, SimpleNamespace(document_service=None), capture=capture,
        visibility=NotebookVisibility(jev, policy()),
    )
    results = iter([
        {"data": [{"id": "message-1", "message": f"Revenue rose. {LONG_TEXT}", "score": 0.9}]},
        {"data": [{"id": "message-2", "message": "Costs fell.", "score": 0.9}]},
    ])

    async def tool_result(*_args):
        return next(results)

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", tool_result)

    events = [event async for event in executor.execute()]

    assert events[-1]["event"] == "response"
    # Step 2 shows M1 as usual (a tool just returned it); step 3 hides it.
    assert "Revenue rose." in llm.calls[1]["user"]
    assert "Revenue rose." not in llm.calls[2]["user"]
    assert "hidden M1" in llm.calls[2]["user"]
    # The agent's last calls were its stated intent.
    assert "revenue" in jev.requests[0]["state"]["last_intent"]
    steps = [payload for kind, payload in capture.events if kind == "step"]
    assert steps[0]["visibility"] == {"step": 1, "phase": "PLAN"}
    # The notebook is released with the run; the capture keeps the decision.
    (first,) = steps[2]["visibility"]["levels"]
    assert first.startswith("message:") and "message-1" in first
    assert steps[2]["visibility"]["levels"] == {first: "hide"}
    assert steps[2]["visibility"]["handles"] == {first: "M1"}
    assert capture.inputs["notebook_visibility"] is True
    assert capture.finished[1]["visibility"]["records_shown_briefly"] == 1


async def test_a_failing_scorer_never_fails_the_run(monkeypatch):
    class Broken:
        async def levels_for_step(self, *_args, **_kwargs):
            raise RuntimeError("boom")

        def summary(self, _run):
            return {}

    llm = ScriptedLLM([
        [tool_call_event("submit_answer", '{"content": "Done."}', "a-1"), completed_event()],
    ])
    run = make_run(notebook_visibility=True)
    executor = AgentExecutor(
        run, llm, SimpleNamespace(document_service=None), visibility=Broken(),
    )

    events = [event async for event in executor.execute()]

    assert events[-1]["event"] == "response"


def test_a_run_without_visibility_ignores_a_scorer():
    run = make_run()
    executor = AgentExecutor(
        run, ScriptedLLM([]), SimpleNamespace(document_service=None),
        visibility=NotebookVisibility(FakeJev(), policy()),
    )

    assert executor._visibility is None


# --- the orchestrator --------------------------------------------------------


@pytest.mark.parametrize("case", ["disabled", "no_client", "no_key"])
def test_the_orchestrator_scores_only_when_visibility_is_on_and_jev_can_answer(
    monkeypatch, case,
):
    from common.schema.jev import JevSettings

    monkeypatch.setenv("JEV_API_KEY", "" if case == "no_key" else "key")
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    settings = JevSettings(visibility_mode="disabled" if case == "disabled" else "active")
    orchestrator = AgentOrchestrator(
        None, config_manager=None, jev_client=None if case == "no_client" else FakeJev(),
    )

    assert orchestrator._notebook_visibility(SimpleNamespace(jev=settings), None) is None


def test_the_orchestrator_builds_a_scorer_with_the_frozen_policy(monkeypatch):
    from common.schema.jev import JevSettings

    monkeypatch.setenv("JEV_API_KEY", "key")
    settings = JevSettings(visibility_mode="active", visibility_min_choice_confidence=0.8)
    orchestrator = AgentOrchestrator(None, config_manager=None, jev_client=FakeJev())

    visibility = orchestrator._notebook_visibility(
        SimpleNamespace(jev=settings), SimpleNamespace(count_tokens=len),
    )

    assert visibility.policy.visibility_min_choice_confidence == 0.8
    assert visibility.token_counter is len
