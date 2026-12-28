import json
from types import SimpleNamespace

import pytest

from core.agent.executor import AgentExecutor
from core.agent.replay import RecordedRun, replay
from core.agent.run import AgentRunLimits
from core.agent.run_capture import RunCapture
from tests.unit.core.agent.test_executor_loop_contract import (
    ScriptedLLM,
    completed_event,
    make_run,
    tool_call_event,
)

pytestmark = pytest.mark.no_network

RAW = {"data": [{"id": "message-1", "message": "Profile changed", "score": 0.9}]}


def words(text):
    return len(text.split())


class MemoryCapture(RunCapture):
    """A RunCapture that keeps the rows it would write, as Postgres returns them."""

    def __init__(self, run):
        super().__init__(
            None, run_id=run.run_id, user_name=run.user_name, project_id=run.project_id,
            session_id=run.session_id, readable_project_ids=[], max_bytes=1_000_000,
            max_runs_per_project=10,
        )

    async def start(self, inputs):
        from core.agent.run_capture import _dumps

        self.inputs = json.loads(_dumps(inputs))
        self.started = True

    async def finish(self, status, outcome):
        from core.agent.run_capture import _dumps

        self.status, self.outcome = status, json.loads(_dumps(outcome))
        self.rows = [{"kind": kind, "payload": json.loads(text)} for kind, text in self._events]

    def recorded(self):
        return RecordedRun.from_rows(
            {"run_id": self.run_id, "user_name": self._user_name,
             "project_id": self._project_id, "session_id": self._session_id,
             "status": self.status, "inputs": self.inputs, "outcome": self.outcome,
             "truncated": self.truncated},
            self.rows,
        )


def scripted_run():
    return [
        [
            tool_call_event(
                "search_knowledge_messages", '{"query": "profile", "limit": 3}', "search-1",
            ),
            completed_event(),
        ],
        [
            tool_call_event("submit_answer", '{"content": "Draft."}', "submit-1"),
            completed_event(),
        ],
        [
            tool_call_event("submit_answer", '{"content": "It changed."}', "submit-2"),
            completed_event(),
        ],
    ]


async def capture_a_run(monkeypatch, *, visibility=None, script=None, results=None):
    run = make_run(
        # One more step and call when a script adds a step.
        limits=AgentRunLimits(
            max_attempts=3 if script is None else 4, max_calls=3 if script is None else 4,
        ),
        notebook_visibility=visibility is not None,
    )
    results = iter(results) if results is not None else None
    capture = MemoryCapture(run)
    executor = AgentExecutor(
        run, ScriptedLLM(script or scripted_run()), SimpleNamespace(document_service=None),
        capture=capture,
        **({"visibility": visibility} if visibility is not None else {}),
    )

    async def evidence_result(*_args):
        return next(results) if results is not None else RAW

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", evidence_result)
    [event async for event in executor.execute()]
    monkeypatch.undo()
    return capture.recorded()


async def test_replaying_a_run_on_the_same_code_builds_the_same_prompts(monkeypatch):
    recorded = await capture_a_run(monkeypatch)

    report = await replay(recorded, model="recorded", tools="strict", count_tokens=words)

    assert report["replay"]["status"] == "answered"
    assert report["replay"]["divergence"] is None
    assert report["replay"]["steps"] == report["original"]["steps"] == 3
    assert report["replay"]["recorded_results_served"] == 1
    assert report["replay"]["final_content"] == "It changed."
    for step in report["steps"]:
        assert step["original_prompt_tokens"] > 0
        assert step["delta"] == 0, step
        assert step["replay_calls"] == step["original_calls"]
    assert [step["original_phase"] for step in report["steps"]] == [
        "PLAN", "EXECUTE", "SYNTHESIZE",
    ]
    assert all(
        step["replay_tool_count"] == step["original_tool_count"] for step in report["steps"]
    )


async def test_a_prompt_change_shows_as_a_per_step_token_delta(monkeypatch):
    recorded = await capture_a_run(monkeypatch)
    from core.agent import prompt_context

    original = prompt_context.build_evidence_context
    monkeypatch.setattr(
        "core.agent.executor.build_evidence_context",
        lambda ctx, *args: original(ctx, *args) + " EXTRA" * 50,
    )
    monkeypatch.setattr(
        "core.agent.executor_context.build_evidence_context",
        lambda ctx, *args: original(ctx, *args) + " EXTRA" * 50,
    )

    report = await replay(recorded, count_tokens=words)

    deltas = [step["delta"] for step in report["steps"]]
    assert deltas[0] == 0  # no evidence yet in the first step
    assert all(delta >= 50 for delta in deltas[1:])


class LiveLLM(ScriptedLLM):
    """A model that chooses differently from the recorded one."""


async def test_strict_replay_stops_at_a_call_the_original_run_did_not_make(monkeypatch):
    recorded = await capture_a_run(monkeypatch)
    live = LiveLLM([
        [tool_call_event("search_knowledge_messages", '{"query": "salary"}', "s-1"),
         completed_event()],
    ])

    report = await replay(
        recorded, model="live", tools="strict", count_tokens=words, live_llm=live,
    )

    assert report["replay"]["status"] == "diverged"
    assert report["replay"]["divergence"] == {
        "reason": "tool call not in the recording",
        "tool": "search_knowledge_messages", "args": {"query": "salary"},
    }


async def test_lenient_replay_tells_the_agent_and_goes_on(monkeypatch):
    recorded = await capture_a_run(monkeypatch)
    live = LiveLLM([
        [tool_call_event("search_knowledge_messages", '{"query": "salary"}', "s-1"),
         completed_event()],
        [tool_call_event("search_knowledge_messages", '{"query": "profile", "limit": 3}',
                         "s-2"),
         completed_event()],
        [tool_call_event("submit_answer", '{"content": "Draft."}', "a-1"), completed_event()],
        [tool_call_event("submit_answer", '{"content": "Done."}', "a-2"), completed_event()],
    ])

    report = await replay(
        recorded, model="live", tools="lenient", count_tokens=words, live_llm=live,
    )

    assert report["replay"]["divergence"] is None
    assert report["replay"]["calls_not_recorded"][0]["args"] == {"query": "salary"}
    assert report["replay"]["recorded_results_served"] == 1
    assert report["replay"]["status"] == "answered"
    assert report["replay"]["final_content"] == "Done."
    # The agent is told plainly that the call was not recorded.
    assert "Replay: no recorded result for search_knowledge_messages" in live.calls[1]["user"]
    # Every replayed step's calls reach the report, the last one included.
    assert [step["replay_calls"] for step in report["steps"]] == [
        ["search_knowledge_messages"], ["search_knowledge_messages"],
        ["submit_answer"], ["submit_answer"],
    ]


async def test_recorded_replay_stops_when_it_needs_a_step_the_run_never_took(monkeypatch):
    recorded = await capture_a_run(monkeypatch)
    recorded.events = [
        event for event in recorded.events
        if not (event[0] == "step_output" and event[1]["calls"]
                and event[1]["calls"][0]["name"] == "submit_answer")
    ]

    report = await replay(recorded, count_tokens=words)

    assert report["replay"]["status"] == "diverged"
    assert report["replay"]["divergence"]["reason"] == (
        "the replay took a step the original run did not"
    )


async def test_a_run_captured_with_notebook_levels_replays_with_the_same_levels(monkeypatch):
    from common.schema.jev import JevPolicy
    from core.agent.notebook_visibility import NotebookVisibility
    from tests.unit.core.agent.test_notebook_visibility import FakeJev

    visibility = NotebookVisibility(
        FakeJev({"M1": "hide"}), JevPolicy(visibility_mode="active"),
    )
    search_again = [
        tool_call_event("search_knowledge_messages", '{"query": "other"}', "search-2"),
        completed_event(),
    ]
    script = scripted_run()
    script.insert(1, search_again)
    other = {"data": [{"id": "message-2", "message": "Unrelated", "score": 0.5}]}
    recorded = await capture_a_run(
        monkeypatch, visibility=visibility, script=script, results=[RAW, other],
    )
    # The step after the record stopped being fresh hid it.
    levels = [step.step["visibility"].get("levels") for step in recorded.steps()]
    assert list(levels[2].values()) == ["hide"]

    report = await replay(recorded, model="recorded", tools="lenient", count_tokens=words)

    assert report["replay"]["status"] == "answered"
    assert [step["delta"] for step in report["steps"]] == [0, 0, 0, 0]
