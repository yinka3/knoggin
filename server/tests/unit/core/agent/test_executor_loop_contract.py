import asyncio
from copy import deepcopy
from types import SimpleNamespace

import pytest

from common.exceptions import (
    AgentBrainConflictError,
    ConfigurationError,
    LLMBudgetExceededError,
    LLMProviderError,
    ToolExecutionError,
    WorkspaceConflictError,
)
from common.schema.agent.identity import AgentConfig
from common.schema.agent.research import resolve_research_profile
from core.agent.executor import AgentExecutor
from core.agent.executor import _ToolCall as ToolCall
from core.agent.prompt_context import build_evidence_context
from core.agent.run import AgentIdentity, AgentRun, AgentRunLimits
from core.agent.sources.document_selection import build_document_selection_candidate
from core.agent.sources.pasted_text import build_pasted_text_candidates
from infrastructure.llm_client import system_text


def make_run(
    *,
    limits=None,
    research_profile=None,
    initial_source_candidates=None,
    user_query="What changed?",
    document_selection_context=None,
    notebook_visibility=False,
    tiered_tools=False,
    enabled_tools=None,
):
    return AgentRun.open(
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        user_query=user_query,
        run_id="run-1",
        agent=AgentIdentity(
            config=AgentConfig(
                id="agent-1",
                name="Researcher",
                persona={
                    "attention_bias": "evidence",
                    "reasoning_style": "methodical",
                    "social_temperament": "calm",
                    "communication_signature": "clear",
                    "productive_flaw": "overexplains",
                },
            ),
            name="Researcher",
            persona="Careful and evidence-led",
        ),
        limits=limits or AgentRunLimits(max_attempts=3, max_calls=4),
        research_profile=research_profile,
        initial_source_candidates=initial_source_candidates,
        document_selection_context=document_selection_context,
        notebook_visibility=notebook_visibility,
        tiered_tools=tiered_tools,
        enabled_tools=enabled_tools,
    )


class ScriptedLLM:
    agent_model = "architect"
    extraction_model = "librarian"
    small_model = "clerk"

    def __init__(self, steps):
        self.steps = list(steps)
        self.calls = []

    async def stream_with_tools(self, **kwargs):
        # Record the joined system prompt; the executor sends cacheable parts.
        self.calls.append({**kwargs, "system": system_text(kwargs["system"])})
        for event in self.steps.pop(0):
            yield event

    def count_tokens(self, text):
        return len(text.split())

    async def generate_text(self, **_kwargs):
        return "A concise evidence summary."


@pytest.mark.no_network
async def test_steer_enters_the_next_model_prompt_after_an_active_step():
    llm = ScriptedLLM([
        [{"event": "step_error", "data": {"kind": "provider", "message": "retry"}}],
        [tool_call_event("submit_answer", '{"content":"done"}', "submit-1"), completed_event()],
    ])
    run = make_run(user_query="Original request")
    calls = 0

    async def take_steer():
        nonlocal calls
        calls += 1
        return {
            2: {"steer_id": "steer-1", "instruction": "Focus on recovery"},
            3: {"steer_id": "steer-2", "instruction": "Check the timeline"},
        }.get(calls)

    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None), take_steer=take_steer)
    events = [event async for event in executor._execute_run()]

    assert len(llm.calls) == 2
    assert "Focus on recovery" not in llm.calls[0]["user"]
    assert "Focus on recovery" in llm.calls[1]["user"]
    assert "Check the timeline" in llm.calls[1]["user"]
    assert [event["event"] for event in events][-3:] == [
        "steer_applied", "steer_applied", "response"
    ]


def tool_call_event(name, arguments, call_id):
    return tool_calls_event([(name, arguments, call_id)])


def tool_calls_event(calls):
    return {
        "event": "tool_calls",
        "data": {
            "content": "Calling tools",
            "calls": [
                {"name": name, "arguments": arguments, "id": call_id}
                for name, arguments, call_id in calls
            ],
        },
    }


def completed_event():
    return {
        "event": "step_completed",
        "data": {
            "usage": {
                "prompt_tokens": 3,
                "completion_tokens": 2,
                "total_tokens": 5,
                "approximate": False,
            }
        },
    }


def install_counted_project_briefing(monkeypatch, executor):
    counts = {"brief": 0, "context": 0}

    async def load_brief():
        counts["brief"] += 1
        return "BRIEF_PAYLOAD"

    async def load_context():
        counts["context"] += 1
        return "CONTEXT_PAYLOAD"

    monkeypatch.setattr(executor, "_load_project_brief", load_brief)
    monkeypatch.setattr(executor, "_load_project_context", load_context)
    return counts


@pytest.mark.no_network
async def test_adaptive_greeting_skips_project_briefing_and_answers_directly(
    monkeypatch,
):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Hey! What would you like to work on?"}',
                    "submit-1",
                ),
                completed_event(),
            ]
        ]
    )
    run = make_run(user_query="Hey")
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    counts = install_counted_project_briefing(monkeypatch, executor)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert counts == {"brief": 0, "context": 0}
    assert "<project_brief>" not in llm.calls[0]["system"]
    assert "<project_context>" not in llm.calls[0]["system"]
    assert run.project_briefing.loaded is False
    assert run.project_briefing.transition_count == 0
    assert run.project_briefing.content_token_count == 0


@pytest.mark.no_network
async def test_adaptive_project_memory_request_loads_briefing_before_first_step(
    monkeypatch,
):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "The decision was retained."}',
                    "submit-1",
                ),
                completed_event(),
            ]
        ]
    )
    run = make_run(user_query="What did we decide about the ingestion project?")
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    counts = install_counted_project_briefing(monkeypatch, executor)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert counts == {"brief": 1, "context": 1}
    assert "BRIEF_PAYLOAD" in llm.calls[0]["system"]
    assert "CONTEXT_PAYLOAD" in llm.calls[0]["system"]
    assert run.project_briefing.initial_reason == "explicit_project_memory_intent"
    assert run.project_briefing.load_count == 1
    assert run.project_briefing.content_token_count == 2


@pytest.mark.no_network
async def test_research_mode_loads_briefing_before_the_first_step(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "search_knowledge_messages",
                    '{"query": "source"}',
                    "search-1",
                ),
                completed_event(),
            ]
        ]
    )
    run = make_run(
        user_query="Investigate the source.",
        limits=AgentRunLimits(max_attempts=1, max_calls=1),
        research_profile=resolve_research_profile("research"),
    )
    assert run.set_research_plan(["What changed?"]) is None
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    counts = install_counted_project_briefing(monkeypatch, executor)

    async def searched_evidence(*_args):
        return {"data": [{"id": "message-1", "message": "SOURCE_FACT"}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", searched_evidence)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert counts == {"brief": 1, "context": 1}
    assert run.project_briefing.initial_reason == "research_mode"
    assert "BRIEF_PAYLOAD" in llm.calls[0]["system"]


@pytest.mark.no_network
async def test_document_selection_loads_briefing_before_the_first_step(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "The selected passage is clear."}',
                    "submit-1",
                ),
                completed_event(),
            ]
        ]
    )
    run = make_run(
        user_query="hey",
        document_selection_context={"excerpt": "selected passage"},
    )
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    counts = install_counted_project_briefing(monkeypatch, executor)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert counts == {"brief": 1, "context": 1}
    assert run.project_briefing.initial_reason == "document_selection"
    assert "BRIEF_PAYLOAD" in llm.calls[0]["system"]


@pytest.mark.no_network
async def test_always_mode_loads_briefing_for_a_greeting(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Hey!"}',
                    "submit-1",
                ),
                completed_event(),
            ]
        ]
    )
    run = make_run(
        user_query="hey",
        limits=AgentRunLimits(
            max_attempts=1,
            max_calls=1,
            project_briefing_mode="always",
        ),
    )
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    counts = install_counted_project_briefing(monkeypatch, executor)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert counts == {"brief": 1, "context": 1}
    assert run.project_briefing.initial_reason == "always"
    assert "BRIEF_PAYLOAD" in llm.calls[0]["system"]


@pytest.mark.no_network
async def test_briefing_policy_compares_persistent_prompt_cost_and_steps(monkeypatch):
    async def run_case(mode, query):
        llm = ScriptedLLM(
            [
                [
                    tool_call_event(
                        "submit_answer",
                        '{"content": "Acknowledged."}',
                        "submit-1",
                    ),
                    completed_event(),
                ]
            ]
        )
        run = make_run(
            user_query=query,
            limits=AgentRunLimits(
                max_attempts=1,
                max_calls=1,
                project_briefing_mode=mode,
            ),
        )
        manifest_calls = 0

        async def get_document_manifest():
            nonlocal manifest_calls
            manifest_calls += 1
            return [
                {
                    "original_name": "project-notes.md",
                    "size_bytes": 2048,
                    "chunk_count": 3,
                }
            ]

        executor = AgentExecutor(
            run,
            llm,
            SimpleNamespace(
                document_service=object(),
                get_document_manifest=get_document_manifest,
            ),
        )
        briefing_counts = install_counted_project_briefing(monkeypatch, executor)

        events = [event async for event in executor._execute_run()]
        assert events[-1]["event"] == "response"
        assert len(llm.calls) == 1
        return {
            "briefing_counts": briefing_counts,
            "manifest_calls": manifest_calls,
            "steps": len(llm.calls),
            "prompt_tokens": llm.count_tokens(
                f"{llm.calls[0]['system']}\n{llm.calls[0]['user']}"
            ),
            "system": llm.calls[0]["system"],
        }

    adaptive_greeting = await run_case("adaptive", "Hey")
    always_greeting = await run_case("always", "Hey")
    adaptive_project_question = await run_case(
        "adaptive",
        "What did we decide about this project?",
    )
    always_project_question = await run_case(
        "always",
        "What did we decide about this project?",
    )

    assert adaptive_greeting["briefing_counts"] == {"brief": 0, "context": 0}
    assert adaptive_greeting["manifest_calls"] == 0
    assert "<project_brief>" not in adaptive_greeting["system"]
    assert "<project_context>" not in adaptive_greeting["system"]
    assert "<uploaded_documents>" not in adaptive_greeting["system"]
    assert always_greeting["briefing_counts"] == {"brief": 1, "context": 1}
    assert always_greeting["manifest_calls"] == 1
    assert "<uploaded_documents>" in always_greeting["system"]
    assert adaptive_greeting["prompt_tokens"] < always_greeting["prompt_tokens"]
    assert adaptive_greeting["steps"] == always_greeting["steps"] == 1

    assert adaptive_project_question["briefing_counts"] == {"brief": 1, "context": 1}
    assert adaptive_project_question["manifest_calls"] == 1
    assert (
        adaptive_project_question["prompt_tokens"]
        == always_project_question["prompt_tokens"]
    )
    assert adaptive_project_question["steps"] == always_project_question["steps"] == 1


@pytest.mark.no_network
async def test_adaptive_tool_followup_loads_cached_briefing_once(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "search_knowledge_messages",
                    '{"query": "scope"}',
                    "search-1",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Draft from the retrieved result."}',
                    "draft-1",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Final from the retrieved result."}',
                    "final-1",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(
        user_query="Nice, go to the next one",
        limits=AgentRunLimits(max_attempts=3, max_calls=2),
    )
    manifest_calls = 0

    async def get_document_manifest():
        nonlocal manifest_calls
        manifest_calls += 1
        return [
            {
                "original_name": "project-notes.md",
                "size_bytes": 2048,
                "chunk_count": 3,
            }
        ]

    executor = AgentExecutor(
        run,
        llm,
        SimpleNamespace(
            document_service=object(),
            get_document_manifest=get_document_manifest,
        ),
    )
    counts = install_counted_project_briefing(monkeypatch, executor)

    async def searched_evidence(*_args):
        return {"data": [{"id": "message-1", "message": "SCOPE_FACT"}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", searched_evidence)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert counts == {"brief": 1, "context": 1}
    assert "<project_brief>" not in llm.calls[0]["system"]
    assert "BRIEF_PAYLOAD" in llm.calls[1]["system"]
    assert "BRIEF_PAYLOAD" in llm.calls[2]["system"]
    assert "<uploaded_documents>" not in llm.calls[0]["system"]
    assert "project-notes.md" in llm.calls[1]["system"]
    assert "project-notes.md" in llm.calls[2]["system"]
    assert manifest_calls == 1
    assert run.project_briefing.transition_count == 1
    assert run.project_briefing.load_count == 1


@pytest.mark.no_network
async def test_llm_call_telemetry_records_briefing_cost_and_transition(monkeypatch):
    run = make_run(user_query="hey")
    run.request_project_briefing_transition()
    run.record_project_briefing_loaded(
        brief="Project Brief",
        context="Project Context",
        content_token_count=4,
    )
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace())
    emitted = []

    async def capture_emit(*args, **kwargs):
        emitted.append((args, kwargs))

    monkeypatch.setattr("core.agent.executor.emit", capture_emit)
    monkeypatch.setattr("core.agent.executor_tools.emit", capture_emit)

    await executor._emit_llm_call("architect", "high")

    args, kwargs = emitted[0]
    assert args[:3] == ("session-1", "agent", "llm_call")
    assert args[3]["project_briefing"] == {
        "mode": "adaptive",
        "reason": "tool_followup",
        "loaded": True,
        "load_count": 1,
        "transition_count": 1,
        "content_token_count": 4,
    }
    assert kwargs == {"verbose_only": True}


@pytest.mark.no_network
async def test_executor_loop_accumulates_context_across_reasoning_attempts(
    monkeypatch,
):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "search_knowledge_messages",
                    '{"query": "profile", "limit": 3}',
                    "call-1",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "get_entity_recent_activity",
                    '{"entity_name": "Knoggin", "hours": 24}',
                    "call-2",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Both facts are retained."}',
                    "submit-1",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Both facts are retained."}',
                    "submit-2",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(limits=AgentRunLimits(max_attempts=4, max_calls=4))
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    async def fake_execute(_tools, name, _args):
        if name == "search_knowledge_messages":
            return {
                "data": [
                    {
                        "id": "message-1",
                        "message": "LAUNCH_FACT_VIOLET",
                        "score": 0.9,
                    }
                ]
            }
        return {
            "data": [
                {
                    "entity_id": 7,
                    "entity": "Knoggin",
                    "time": 1_700_000_000_000,
                    "evidence": [
                        {
                            "id": "message-2",
                            "session_id": "session-1",
                            "message": "OWNER_FACT_ADA",
                        }
                    ],
                }
            ]
        }

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", fake_execute)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["content"] == "Both facts are retained."
    assert len(llm.calls) == 4
    assert [call["model"] for call in llm.calls] == ["architect"] * 4
    assert [call["reasoning"] for call in llm.calls] == [
        "high",
        "medium",
        "medium",
        "high",
    ]
    assert "CURRENT EXECUTION PHASE: PLAN" in llm.calls[0]["user"]
    assert "CURRENT EXECUTION PHASE: EXECUTE" in llm.calls[1]["user"]
    assert "CURRENT EXECUTION PHASE: SYNTHESIZE" in llm.calls[-1]["user"]
    assert [schema["function"]["name"] for schema in llm.calls[-1]["tools"]] == [
        "request_clarification",
        "submit_answer",
    ]
    assert "LAUNCH_FACT_VIOLET" in llm.calls[-1]["user"]
    assert "OWNER_FACT_ADA" in llm.calls[-1]["user"]
    assert (
        "Activities:\n- ACT1 E1 Knoggin at 1700000000000 (evidence: M2)"
        in llm.calls[-1]["user"]
    )
    assert "Messages:\n- M1: LAUNCH_FACT_VIOLET" in llm.calls[-1]["user"]
    assert run.attempt_count == 4
    assert run.call_count == 2
    assert run.notebook.section_items("messages") == (
        {"id": "message-1", "message": "LAUNCH_FACT_VIOLET", "score": 0.9},
        {
            "id": "message-2",
            "session_id": "session-1",
            "message": "OWNER_FACT_ADA",
        },
    )
    assert run.notebook.section_items("activities") == (
        {
            "entity_id": 7,
            "entity": "Knoggin",
            "time": 1_700_000_000_000,
            "evidence_refs": ["message::session-1:message-2"],
        },
    )
    assert run.usage["total_tokens"] == 20
    assert run.sealed is True
    run.release()
    assert run.released is True


@pytest.mark.no_network
async def test_final_synthesis_receives_each_admitted_evidence_kind(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "search_episodes",
                    '{"query": "launch history"}',
                    "episode-a",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "search_knowledge_messages",
                    '{"query": "launch decision"}',
                    "message-b",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "find_relationship_path",
                    '{"entity_a": "Ada", "entity_b": "Knoggin"}',
                    "path-c",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "read_project_document",
                    '{"document_id": "doc-d"}',
                    "document-d",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "read_web_page",
                    '{"url": "https://example.test/release"}',
                    "web-d",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Draft from all admitted evidence."}',
                    "submit-draft",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Final answer from all admitted evidence."}',
                    "submit-final",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(limits=AgentRunLimits(max_attempts=6, max_calls=5))
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    async def fake_execute(_tools, name, _args):
        if name == "search_episodes":
            return {
                "data": {
                    "resolution": "exact",
                    "results": [
                        {
                            "entity_name": "Knoggin",
                            "episodes": [
                                {
                                    "episode_id": "a3f91c84-1111-4444-8888-111111111111",
                                    "summary": "EPISODE_A",
                                    "first_message_at": "2026-01-01T10:00:00+00:00",
                                    "last_message_at": "2026-01-02T10:00:00+00:00",
                                }
                            ],
                        }
                    ],
                }
            }
        if name == "search_knowledge_messages":
            return {"data": [{"id": "message-b", "message": "MESSAGE_B"}]}
        if name == "find_relationship_path":
            return {"data": [{"entity_a": "Ada", "entity_b": "Knoggin"}]}
        if name == "read_project_document":
            return {
                "data": [
                    {
                        "document_id": "doc-d",
                        "document_name": "evidence.md",
                        "chunk_index": "lines:1-2",
                        "content": "DOCUMENT_D",
                    }
                ]
            }
        if name == "read_web_page":
            return {
                "data": [
                    {
                        "title": "Release source",
                        "url": "https://example.test/release",
                        "content": "WEB_D",
                        "start_line": 1,
                        "end_line": 1,
                        "content_hash": "d" * 64,
                    }
                ]
            }
        raise AssertionError(f"unexpected tool: {name}")

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", fake_execute)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["data"]["content"] == "Final answer from all admitted evidence."
    assert len(llm.calls) == 7
    assert "CURRENT EXECUTION PHASE: SYNTHESIZE" in llm.calls[-1]["user"]
    final_prompt = llm.calls[-1]["user"]
    assert "ep_a3f91c: EPISODE_A" in final_prompt
    assert (
        "chronology: 2026-01-01T10:00:00+00:00 to 2026-01-02T10:00:00+00:00"
        in final_prompt
    )
    assert "Messages:\n- M1: MESSAGE_B" in final_prompt
    assert "Paths:\n- P1: Ada -> Knoggin" in final_prompt
    assert "Documents:\n- D1 evidence.md: DOCUMENT_D" in final_prompt
    assert (
        "Web reads:\n- WR1 Release source: https://example.test/release" in final_prompt
    )
    assert "read passage: WEB_D" in final_prompt
    assert all(
        "Result was not added to the run notebook"
        not in event["data"].get("result", "")
        for event in events
        if event["event"] == "tool_end"
    )


@pytest.mark.no_network
async def test_final_synthesis_receives_episode_reversal_chronology(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "search_episodes",
                    '{"query": "current deployment policy"}',
                    "episodes-1",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Draft based on the later policy."}',
                    "submit-draft",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "The current supported policy is the later replacement."}',
                    "submit-final",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(limits=AgentRunLimits(max_attempts=2, max_calls=1))
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    async def episode_reversal(_tools, name, _args):
        assert name == "search_episodes"
        return {
            "data": {
                "resolution": "exact",
                "results": [
                    {
                        "entity_name": "Knoggin",
                        "episodes": [
                            {
                                "episode_id": "11111111-1111-4444-8888-111111111111",
                                "summary": "OLDER_POLICY: deploy manually.",
                                "first_message_at": "2026-01-01T10:00:00+00:00",
                                "last_message_at": "2026-01-01T10:00:00+00:00",
                            },
                            {
                                "episode_id": "22222222-1111-4444-8888-111111111111",
                                "summary": "LATER_POLICY: deploy through CI.",
                                "first_message_at": "2026-02-01T10:00:00+00:00",
                                "last_message_at": "2026-02-01T10:00:00+00:00",
                            },
                        ],
                    }
                ],
            }
        }

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", episode_reversal)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["data"]["content"] == (
        "The current supported policy is the later replacement."
    )
    final_prompt = llm.calls[-1]["user"]
    assert final_prompt.index("OLDER_POLICY: deploy manually.") < final_prompt.index(
        "LATER_POLICY: deploy through CI."
    )
    assert "chronology: 2026-01-01T10:00:00+00:00" in final_prompt
    assert "chronology: 2026-02-01T10:00:00+00:00" in final_prompt
    assert (
        "Interpret changes using event chronology and explicit corrections"
        in llm.calls[-1]["system"]
    )
    assert (
        "A newer statement replaces an earlier state only\nwhen it establishes a change to the same subject"
        in llm.calls[-1]["system"]
    )


@pytest.mark.no_network
async def test_capacity_rejection_records_no_sources_and_allows_a_narrow_retry(
    monkeypatch,
):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "search_web",
                    '{"query": "wide release history"}',
                    "wide-1",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "search_web",
                    '{"query": "narrow release history"}',
                    "narrow-2",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Draft from the narrow result."}',
                    "submit-draft",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Final from the narrow result."}',
                    "submit-final",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(
        limits=AgentRunLimits(
            max_attempts=4,
            max_calls=3,
            max_accumulated_web_discoveries=1,
        )
    )
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    calls = []

    def web_result(title, url, excerpt, *, query, rank, content_hash):
        return {
            "title": title,
            "url": url,
            "snippet": excerpt,
            "provider": "brave",
            "query": query,
            "rank": rank,
            "source_kind": "web_search_result",
            "source_context": {
                "source_kind": "web_search_result",
                "canonical_url": url,
                "content_hash": content_hash,
                "locator": {
                    "kind": "search_result",
                    "provider": "brave",
                    "query": query,
                    "rank": rank,
                },
                "excerpt": excerpt,
                "metadata": {"title": title, "discovery_snippet": True},
            },
        }

    async def fake_execute(_tools, name, args):
        calls.append((name, args))
        if args["query"] == "wide release history":
            return {
                "data": [
                    web_result(
                        "Wide result one",
                        "https://example.test/wide-one",
                        "WIDE_RESULT_ONE",
                        query=args["query"],
                        rank=1,
                        content_hash="a" * 64,
                    ),
                    web_result(
                        "Wide result two",
                        "https://example.test/wide-two",
                        "WIDE_RESULT_TWO",
                        query=args["query"],
                        rank=2,
                        content_hash="b" * 64,
                    ),
                ]
            }
        return {
            "data": [
                web_result(
                    "Narrow result",
                    "https://example.test/narrow",
                    "NARROW_RESULT",
                    query=args["query"],
                    rank=1,
                    content_hash="c" * 64,
                )
            ]
        }

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", fake_execute)

    events = [event async for event in executor._execute_run()]

    rejection = next(
        event
        for event in events
        if event["event"] == "tool_end" and event["data"].get("call_id") == "wide-1"
    )
    assert rejection == {
        "event": "tool_end",
        "data": {
            "tool": "search_web",
            "result": (
                "Result was not added to the run notebook because it exceeds the "
                "evidence capacity. Try a narrower query or read a smaller document "
                "or web range."
            ),
            "call_id": "wide-1",
        },
    }
    assert "Result was not added to the run notebook" in llm.calls[1]["user"]
    assert "Wide result one" not in llm.calls[1]["user"]
    assert "WIDE_RESULT_ONE" not in llm.calls[1]["user"]
    assert "Found 2 items" not in llm.calls[1]["user"]
    assert "CURRENT EXECUTION PHASE: PLAN" in llm.calls[1]["user"]
    assert calls == [
        ("search_web", {"query": "wide release history"}),
        ("search_web", {"query": "narrow release history"}),
    ]
    assert [candidate.tool_call_id for candidate in run.source_candidates] == [
        "narrow-2"
    ]
    assert [candidate.result_position for candidate in run.source_candidates] == [0]
    assert [item["url"] for item in run.notebook.section_items("web_discoveries")] == [
        "https://example.test/narrow"
    ]
    assert events[-1]["event"] == "response"
    assert [
        source["tool_call_id"] for source in events[-1]["data"]["sources_consulted"]
    ] == ["narrow-2"]


@pytest.mark.no_network
async def test_accepted_unchanged_result_still_records_the_source_consultation(
    monkeypatch,
):
    run = make_run(limits=AgentRunLimits(max_calls=4))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))
    result = {
        "data": [
            {
                "title": "Report",
                "url": "https://example.test/report",
                "content": "Stable report text.",
                "source_context": {
                    "source_kind": "web_page",
                    "canonical_url": "https://example.test/report",
                    "content_hash": "d" * 64,
                    "locator": {
                        "kind": "text_lines",
                        "start_line": 1,
                        "end_line": 1,
                    },
                    "excerpt": "Stable report text.",
                    "metadata": {"title": "Report"},
                },
            }
        ]
    }

    async def same_source(*_args):
        return result

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", same_source)
    for call in (
        ToolCall(
            "read_web_page",
            {"url": "https://example.test/report", "query": "launch"},
            call_id="read-1",
        ),
        ToolCall(
            "read_web_page",
            {"url": "https://example.test/report", "query": "timeline"},
            call_id="read-2",
        ),
    ):
        _ = [event async for event in executor._execute_tools([call], [])]

    assert len(run.notebook.section_items("web_reads")) == 1
    assert [candidate.tool_call_id for candidate in run.source_candidates] == [
        "read-1",
        "read-2",
    ]


@pytest.mark.no_network
async def test_executor_automatically_replans_after_empty_evidence(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event("search_knowledge_messages", '{"query": "missing"}', "search-1"),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer", '{"content": "Still looking."}', "submit-1"
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer", '{"content": "No matching evidence."}', "submit-2"
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(
        limits=AgentRunLimits(
            max_attempts=3,
            max_calls=2,
            empty_result_replan_threshold=1,
        )
    )
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    async def empty_result(*_args):
        return {"data": []}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", empty_result)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["data"]["content"] == "Still looking."
    assert [call["model"] for call in llm.calls] == ["architect", "architect"]
    assert "CURRENT EXECUTION PHASE: PLAN" in llm.calls[1]["user"]


@pytest.mark.no_network
async def test_searching_an_empty_memory_ends_in_an_answer_not_the_attempt_limit(monkeypatch):
    searches = [
        [tool_call_event("search_knowledge_entities", f'{{"query": "SQLite {index}"}}', f"s-{index}"),
         completed_event()]
        for index in range(4)
    ]
    llm = ScriptedLLM([
        *searches,
        [tool_call_event("submit_answer", '{"content": "Nothing in memory; SQLite is an embedded database."}', "answer"),
         completed_event()],
    ])
    run = make_run(limits=AgentRunLimits(
        max_attempts=15, max_calls=15, empty_result_replan_threshold=2,
        empty_replans_before_answer=2,
    ))
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    async def empty_result(*_args):
        return {"data": []}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", empty_result)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["content"].startswith("Nothing in memory")
    # Two empty steps force a replan; two more empty steps go straight to answering.
    assert len(llm.calls) == 5
    assert "CURRENT EXECUTION PHASE: SYNTHESIZE" in llm.calls[4]["user"]


@pytest.mark.no_network
@pytest.mark.parametrize("mode", ["research", "deep_research"])
async def test_research_modes_reject_ungrounded_terminal_answers(mode):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Ungrounded answer."}',
                    "submit-ungrounded",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "request_clarification",
                    '{"question": "Which evidence should I investigate?"}',
                    "clarify-after-rejection",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(
        limits=AgentRunLimits(max_attempts=2, max_calls=1),
        research_profile=resolve_research_profile(mode),
    )
    assert run.set_research_plan(["What changed?"]) is None
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    events = [event async for event in executor._execute_run()]

    assert events == [
        {
            "event": "clarification",
            "data": {
                "question": "Which evidence should I investigate?",
                "usage": run.usage,
            },
        }
    ]
    assert run.call_count == 0
    assert len(llm.calls) == 2
    assert all("CURRENT EXECUTION PHASE: PLAN" in call["user"] for call in llm.calls)
    assert (
        "Research mode requires grounded investigation evidence before submit_answer."
        in llm.calls[1]["user"]
    )


@pytest.mark.no_network
async def test_research_requires_read_content_after_document_listing(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event("list_project_documents", "{}", "list-documents"),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "The listing is enough."}',
                    "submit-metadata",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "read_project_document",
                    '{"document_id": "document-1"}',
                    "read-document",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Draft from the read passage.", "research_coverage": [{"subquestion": "What changed?", "supporting_references": [], "unresolved_gap": "The exact notebook reference was not retained."}]}',
                    "submit-draft",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Final answer from the read passage.", "research_coverage": [{"subquestion": "What changed?", "supporting_references": [], "unresolved_gap": "The exact notebook reference was not retained."}]}',
                    "submit-final",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(
        limits=AgentRunLimits(max_attempts=4, max_calls=2),
        research_profile=resolve_research_profile("research"),
    )
    assert run.set_research_plan(["What changed?"]) is None
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    dispatched = []

    async def document_results(_tools, name, args):
        dispatched.append((name, args))
        if name == "list_project_documents":
            return {
                "data": [
                    {
                        "document_id": "document-1",
                        "document_name": "brief.md",
                    }
                ]
            }
        if name == "read_project_document":
            return {
                "data": [
                    {
                        "document_id": "document-1",
                        "document_name": "brief.md",
                        "content": "The read document contains the answer.",
                    }
                ]
            }
        raise AssertionError(f"unexpected tool: {name}")

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", document_results)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["content"] == "Final answer from the read passage."
    assert events[-1]["data"]["artifact"]["kind"] == "research_brief"
    assert dispatched == [
        ("list_project_documents", {}),
        ("read_project_document", {"document_id": "document-1"}),
    ]
    assert len(llm.calls) == 5
    assert (
        "Research mode requires grounded investigation evidence before submit_answer."
        in llm.calls[2]["user"]
    )


@pytest.mark.no_network
@pytest.mark.parametrize("mode", ["research", "deep_research"])
async def test_research_fallback_requires_grounded_investigation_evidence(mode):
    llm = ScriptedLLM([])
    summary_calls = []

    async def generate_summary(**kwargs):
        summary_calls.append(kwargs)
        return "This should not become a research answer."

    llm.generate_text = generate_summary
    run = make_run(research_profile=resolve_research_profile(mode))
    run.notebook.apply("edit_agent_brain", {"data": {"success": True}})
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    event = await executor._fallback()

    assert event == {
        "event": "clarification",
        "data": {
            "question": (
                "I couldn't complete the research because I didn't gather usable "
                "evidence. Which source or detail should I investigate?"
            ),
            "usage": run.usage,
            "fallback": True,
        },
    }
    assert summary_calls == []
    assert run.final_content is None
    assert run.sealed is True


@pytest.mark.no_network
async def test_research_fallback_summarizes_grounded_evidence(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "search_knowledge_messages",
                    '{"query": "release"}',
                    "search-release",
                ),
                completed_event(),
            ]
        ]
    )
    run = make_run(
        limits=AgentRunLimits(max_attempts=1, max_calls=1),
        research_profile=resolve_research_profile("research"),
    )
    assert run.set_research_plan(["What changed?"]) is None
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    async def grounded_result(*_args):
        return {
            "data": [
                {
                    "id": "message-1",
                    "message": "The release notes describe the change.",
                }
            ]
        }

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", grounded_result)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["fallback"] is True
    assert events[-1]["data"]["artifact"]["kind"] == "research_brief"
    assert run.final_content == "A concise evidence summary."


def _validated_initial_source_candidates(kind):
    if kind == "pasted_text":
        return build_pasted_text_candidates(
            project_id="project-1",
            session_id="session-1",
            source_message_id=1,
            message_content="Evidence supplied by the user:\n```text\nRelevant fact.\n```",
            agent_run_id="run-1",
        )
    return [
        build_document_selection_candidate(
            project_id="project-1",
            session_id="session-1",
            agent_run_id="run-1",
            selection_context={
                "document_id": "document-1",
                "project_id": "project-1",
                "document_name": "brief.md",
                "relative_path": "notes/brief.md",
                "extension": ".md",
                "content_hash": "a" * 64,
                "parse_snapshot_id": "snapshot-1",
                "locator": {"kind": "text_lines", "start_line": 1, "end_line": 1},
                "excerpt": "Relevant selected document fact.",
            },
        )
    ]


@pytest.mark.no_network
@pytest.mark.parametrize("source_kind", ["pasted_text", "document_selection"])
async def test_research_accepts_validated_supplied_evidence_without_dispatch(
    source_kind,
):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Answer from supplied evidence.", "research_coverage": [{"subquestion": "What changed?", "supporting_references": [], "unresolved_gap": "Evidence was supplied outside the run notebook."}]}',
                    "submit-supplied",
                ),
                completed_event(),
            ]
        ]
    )
    run = make_run(
        limits=AgentRunLimits(max_attempts=1, max_calls=1),
        research_profile=resolve_research_profile("research"),
        initial_source_candidates=_validated_initial_source_candidates(source_kind),
    )
    assert run.set_research_plan(["What changed?"]) is None
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["artifact"]["kind"] == "research_brief"
    assert run.call_count == 0
    assert len(llm.calls) == 1
    assert [
        event["data"]["tool"] for event in events if event["event"] == "tool_start"
    ] == []
    assert events[-1]["data"]["sources_consulted"][0][
        "encounter_kind"
    ] == source_kind.replace("pasted_text", "user_pasted_text")


@pytest.mark.no_network
async def test_research_coverage_nested_in_the_artifact_is_accepted():
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Answer from supplied evidence.", "artifact": {"kind": "research_brief", "title": "Brief", "blocks": [{"kind": "markdown", "content": "Answer."}], "research_coverage": [{"subquestion": "What changed?", "supporting_references": [], "unresolved_gap": "Evidence was supplied outside the run notebook."}]}}',
                    "submit-nested",
                ),
                completed_event(),
            ]
        ]
    )
    run = make_run(
        limits=AgentRunLimits(max_attempts=1, max_calls=1),
        research_profile=resolve_research_profile("research"),
        initial_source_candidates=_validated_initial_source_candidates("pasted_text"),
    )
    assert run.set_research_plan(["What changed?"]) is None
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["artifact"]["title"] == "Brief"


@pytest.mark.no_network
async def test_research_coverage_given_both_top_level_and_nested_is_accepted():
    # The nested copy used to stay in the artifact, whose schema forbids it,
    # so a valid answer was rejected.
    coverage = (
        '[{"subquestion": "What changed?", "supporting_references": [], '
        '"unresolved_gap": "Evidence was supplied outside the run notebook."}]'
    )
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Answer from supplied evidence.", '
                    f'"research_coverage": {coverage}, '
                    '"artifact": {"kind": "research_brief", "title": "Brief", '
                    '"blocks": [{"kind": "markdown", "content": "Answer."}], '
                    f'"research_coverage": {coverage}}}}}',
                    "submit-both",
                ),
                completed_event(),
            ]
        ]
    )
    run = make_run(
        limits=AgentRunLimits(max_attempts=1, max_calls=1),
        research_profile=resolve_research_profile("research"),
        initial_source_candidates=_validated_initial_source_candidates("pasted_text"),
    )
    assert run.set_research_plan(["What changed?"]) is None
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["artifact"]["title"] == "Brief"


@pytest.mark.no_network
async def test_research_plan_is_frozen_before_completion():
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "set_research_plan",
                    '{"subquestions": ["What changed?", "Why did it change?"]}',
                    "set-plan",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Incomplete answer.", "research_coverage": '
                    '[{"subquestion": "What changed?", "supporting_references": [], '
                    '"unresolved_gap": "Supplied evidence was outside the notebook."}]}',
                    "submit-incomplete",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(
        limits=AgentRunLimits(max_attempts=2, max_calls=1),
        research_profile=resolve_research_profile("research"),
        initial_source_candidates=_validated_initial_source_candidates("pasted_text"),
    )
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "error"
    assert run.research_subquestions == ("What changed?", "Why did it change?")
    assert {
        schema["function"]["name"] for schema in llm.calls[0]["tools"]
    } == {"request_clarification", "set_research_plan"}
    assert "set_research_plan" not in {
        schema["function"]["name"] for schema in llm.calls[1]["tools"]
    }


@pytest.mark.no_network
async def test_invalid_research_plan_is_rejected_before_investigation():
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "set_research_plan",
                    '{"subquestions": []}',
                    "invalid-plan",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "request_clarification",
                    '{"question": "What should the research focus on?"}',
                    "clarify-plan",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(
        limits=AgentRunLimits(max_attempts=2, max_calls=1),
        research_profile=resolve_research_profile("research"),
    )
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "clarification"
    assert run.research_subquestions == ()
    assert "requires 1-12 non-empty" in llm.calls[1]["user"]


@pytest.mark.no_network
async def test_deep_research_performs_one_gap_review_before_synthesis(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "read_web_page",
                    '{"url": "https://primary.example.test/release"}',
                    "read-primary",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Evidence is sufficient after review.", "research_coverage": [{"subquestion": "What changed?", "supporting_references": [], "unresolved_gap": "Final notebook reference selection remains."}]}',
                    "submit-gap-review",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Final deep-research answer.", "research_coverage": [{"subquestion": "What changed?", "supporting_references": [], "unresolved_gap": "No material gap remains beyond the cited answer."}]}',
                    "submit-synthesis",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(
        limits=AgentRunLimits(max_attempts=2, max_calls=1),
        research_profile=resolve_research_profile("deep_research"),
    )
    assert run.set_research_plan(["What changed?"]) is None
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    dispatched = []

    async def primary_source(_tools, name, args):
        dispatched.append((name, args))
        return {
            "data": [
                {
                    "title": "Official primary release note",
                    "url": "https://primary.example.test/release",
                    "content": "The primary source directly answers the question.",
                    "source_context": {
                        "source_kind": "web_page",
                        "canonical_url": "https://primary.example.test/release",
                        "content_hash": "b" * 64,
                        "locator": {
                            "kind": "text_lines",
                            "start_line": 1,
                            "end_line": 1,
                        },
                        "excerpt": "The primary source directly answers the question.",
                        "metadata": {"title": "Official primary release note"},
                    },
                }
            ]
        }

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", primary_source)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["artifact"]["kind"] == "research_report"
    assert dispatched == [
        ("read_web_page", {"url": "https://primary.example.test/release"})
    ]
    assert run.deep_research_gap_review_count == 1
    assert len(llm.calls) == 3
    assert [call["model"] for call in llm.calls] == [
        "architect",
        "architect",
        "architect",
    ]
    assert [call["reasoning"] for call in llm.calls] == ["high", "high", "high"]
    assert "CURRENT EXECUTION PHASE: PLAN" in llm.calls[0]["user"]
    assert "CURRENT EXECUTION PHASE: PLAN" in llm.calls[1]["user"]
    assert "<deep_research_gap_review>" in llm.calls[1]["user"]
    assert "CURRENT EXECUTION PHASE: SYNTHESIZE" in llm.calls[2]["user"]


@pytest.mark.no_network
async def test_executor_reserves_one_synthesis_attempt_after_normal_budget(
    monkeypatch,
):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "search_knowledge_messages",
                    '{"query": "profile", "limit": 3}',
                    "search-1",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Draft answer."}',
                    "submit-draft",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Final answer."}',
                    "submit-final",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(limits=AgentRunLimits(max_attempts=2, max_calls=2))
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    async def evidence_result(*_args):
        return {
            "data": [{"id": "message-1", "message": "Profile changed", "score": 0.9}]
        }

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", evidence_result)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["data"]["content"] == "Final answer."
    # One model per run keeps the provider prompt cache warm across steps.
    assert [call["model"] for call in llm.calls] == [
        "architect",
        "architect",
        "architect",
    ]
    assert "CURRENT EXECUTION PHASE: SYNTHESIZE" in llm.calls[-1]["user"]
    assert run.attempt_count == 3
    assert run.synthesis_attempt_count == 1


@pytest.mark.no_network
@pytest.mark.parametrize(
    "code", [
        "llm_budget_exhausted", "prompt_budget_exceeded", "provider_context_limit",
        "model_not_configured",
    ],
)
async def test_synthesis_out_of_budget_keeps_the_submitted_answer(monkeypatch, code):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "search_knowledge_messages", '{"query": "profile", "limit": 3}', "search-1",
                ),
                completed_event(),
            ],
            [
                tool_call_event("submit_answer", '{"content": "Draft answer."}', "submit-draft"),
                completed_event(),
            ],
            [
                {"event": "step_error", "data": {
                    "kind": "provider", "message": "out of budget", "code": code,
                    "retryable": False,
                }},
            ],
        ]
    )
    run = make_run(limits=AgentRunLimits(max_attempts=2, max_calls=2))
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    async def evidence_result(*_args):
        return {"data": [{"id": "message-1", "message": "Profile changed", "score": 0.9}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", evidence_result)

    events = [event async for event in executor._execute_run()]

    assert "CURRENT EXECUTION PHASE: SYNTHESIZE" in llm.calls[-1]["user"]
    assert events[-1]["data"]["content"] == "Draft answer."


@pytest.mark.no_network
async def test_executor_replans_after_mixed_terminal_batch_without_dispatch(
    monkeypatch,
):
    secret = "RAW_SENSITIVE_MIXED_BATCH_VALUE"
    llm = ScriptedLLM(
        [
            [
                tool_calls_event(
                    [
                        (
                            "submit_answer",
                            '{"content": "This answer must not be accepted."}',
                            "submit-mixed",
                        ),
                        (
                            "search_knowledge_messages",
                            f'{{"query": "{secret}"}}',
                            "search-mixed",
                        ),
                    ]
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "request_clarification",
                    '{"question": "Which profile should I use?"}',
                    "clarify-after-mixed",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(limits=AgentRunLimits(max_attempts=2, max_calls=2))
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    dispatched = []

    async def fake_execute(_tools, name, args):
        dispatched.append((name, args))
        return {"data": []}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", fake_execute)

    events = [event async for event in executor._execute_run()]

    assert [event["event"] for event in events] == ["clarification"]
    assert events[-1]["event"] == "clarification"
    assert dispatched == []
    assert run.call_count == 0
    assert run.tool_call_counts == {}
    assert len(llm.calls) == 2
    assert all("CURRENT EXECUTION PHASE: PLAN" in call["user"] for call in llm.calls)
    assert "Terminal protocol tools must be called alone." in llm.calls[1]["user"]
    assert secret not in llm.calls[1]["user"]


@pytest.mark.no_network
async def test_executor_carries_admitted_sources_into_a_clarification():
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "request_clarification",
                    '{"question": "Which part should I verify?"}',
                    "clarify-with-source",
                ),
                completed_event(),
            ]
        ]
    )
    run = make_run(
        initial_source_candidates=_validated_initial_source_candidates("pasted_text")
    )
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    events = [event async for event in executor._execute_run()]

    assert [event["event"] for event in events] == ["clarification"]
    assert events[0]["data"]["sources_consulted"][0]["source_kind"] == (
        "user_pasted_text"
    )


@pytest.mark.no_network
async def test_executor_rejects_hidden_synthesis_write_without_dispatch(monkeypatch):
    secret = "RAW_SENSITIVE_SYNTHESIS_VALUE"
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "search_knowledge_messages",
                    '{"query": "profile", "limit": 3}',
                    "search-1",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Draft answer."}',
                    "submit-draft",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "edit_agent_brain",
                    (
                        '{"section": "Role", "content": "'
                        f"{secret}"
                        '", "expected_revision": 1}'
                    ),
                    "edit-hidden",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "request_clarification",
                    '{"question": "Which detail should I verify?"}',
                    "clarify-after-synthesis",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(limits=AgentRunLimits(max_attempts=4, max_calls=2))
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    dispatched = []

    async def fake_execute(_tools, name, args):
        dispatched.append((name, args))
        if name == "search_knowledge_messages":
            return {
                "data": [
                    {
                        "id": "message-1",
                        "message": "Profile changed",
                        "score": 0.9,
                    }
                ]
            }
        return {"data": {"success": True}}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", fake_execute)

    events = [event async for event in executor._execute_run()]

    # The rejected synthesis falls back to the answer submitted before it.
    assert events[-1]["event"] == "response"
    assert events[-1]["data"]["content"] == "Draft answer."
    assert secret not in str(events[-1]["data"])
    assert [
        event["data"]["tool"] for event in events if event["event"] == "tool_start"
    ] == ["search_knowledge_messages"]
    assert dispatched == [("search_knowledge_messages", {"query": "profile", "limit": 3})]
    assert run.call_count == 1
    assert len(llm.calls) == 3
    assert "CURRENT EXECUTION PHASE: SYNTHESIZE" in llm.calls[2]["user"]
    assert [schema["function"]["name"] for schema in llm.calls[2]["tools"]] == [
        "request_clarification",
        "submit_answer",
    ]


@pytest.mark.no_network
async def test_topic_context_evidence_triggers_final_synthesis(monkeypatch):
    llm = ScriptedLLM(
        [
            [
                tool_call_event(
                    "load_project_topic_context",
                    '{"topics": ["Work", "Finance"]}',
                    "topics-1",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Draft answer."}',
                    "submit-draft",
                ),
                completed_event(),
            ],
            [
                tool_call_event(
                    "submit_answer",
                    '{"content": "Final answer."}',
                    "submit-final",
                ),
                completed_event(),
            ],
        ]
    )
    run = make_run(limits=AgentRunLimits(max_attempts=3, max_calls=2))
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    async def topic_context_result(*_args):
        return {
            "data": {
                "Work": {
                    "entities": [{"name": "Acme"}],
                    "messages": [
                        {
                            "id": "msg_7",
                            "message": "The offer changes compensation.",
                        }
                    ],
                }
            }
        }

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", topic_context_result)

    events = [event async for event in executor._execute_run()]

    assert events[-1]["data"]["content"] == "Final answer."
    assert "load_project_topic_context" in [
        schema["function"]["name"] for schema in llm.calls[0]["tools"]
    ]
    assert "CURRENT EXECUTION PHASE: SYNTHESIZE" in llm.calls[-1]["user"]
    messages = run.notebook.section_items("messages")
    assert messages[0]["id"] == "msg_7"
    assert messages[0]["context"][0]["content"] == ("The offer changes compensation.")


@pytest.mark.no_network
async def test_executor_loop_enforces_duplicate_tool_and_global_limits(
    monkeypatch,
):
    run = make_run(
        limits=AgentRunLimits(
            max_calls=4,
            tool_limits=(("search_knowledge_messages", 2),),
        )
    )
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace())

    async def fake_execute(_tools, _name, args):
        return {"data": [{"id": args["query"], "message": args["query"]}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", fake_execute)

    results = []
    events = [
        event
        async for event in executor._execute_tools(
            [
                ToolCall("search_knowledge_messages", {"query": "one"}, call_id="one"),
                ToolCall("search_knowledge_messages", {"query": "one"}, call_id="dup"),
                ToolCall("search_knowledge_messages", {"query": "two"}, call_id="two"),
                ToolCall("search_knowledge_messages", {"query": "three"}, call_id="three"),
            ],
            results,
        )
    ]

    errors = [event for event in events if event["event"] == "tool_error"]
    assert len(errors) == 2
    assert errors[0]["data"]["error"] == "Duplicate call skipped"
    assert errors[1]["data"]["error"] == (
        "Call limit reached for search_knowledge_messages"
    )
    assert run.call_count == 2
    assert run.tool_call_counts == {"search_knowledge_messages": 2}
    assert [item["id"] for item in run.notebook.section_items("messages")] == [
        "one",
        "two",
    ]


@pytest.mark.no_network
async def test_retryable_tool_failure_can_be_retried_with_the_same_arguments(
    monkeypatch,
):
    run = make_run()
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace())
    attempts = []

    async def flaky_execute(_tools, _name, args):
        attempts.append(args["query"])
        if len(attempts) == 1:
            raise ToolExecutionError(
                "search_knowledge_messages", "Search is busy", retryable=True
            )
        return {"data": [{"id": args["query"], "message": args["query"]}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", flaky_execute)

    def call(call_id):
        return ToolCall("search_knowledge_messages", {"query": "one"}, call_id=call_id)

    first = [event async for event in executor._execute_tools([call("first")], [])]
    retry = [event async for event in executor._execute_tools([call("retry")], [])]

    assert first[-1]["event"] == "tool_error"
    assert first[-1]["data"]["retryable"] is True
    assert not any(event["event"] == "tool_error" for event in retry)
    assert attempts == ["one", "one"]
    # The retry still counts toward the run's call limit.
    assert run.call_count == 2


@pytest.mark.no_network
async def test_fallback_summary_uses_all_canonical_evidence_categories():
    llm = ScriptedLLM([])
    run = make_run()
    run.notebook.apply(
        "search_episodes",
        {
            "data": {
                "resolution": "direct",
                "results": [
                    {
                        "entity_name": "Ada",
                        "episodes": [{"episode_id": "ep-1", "summary": "Found clue"}],
                    }
                ],
            }
        },
    )
    run.notebook.apply(
        "find_relationship_path",
        {"data": [{"entity_a": "Ada", "entity_b": "Knoggin", "step": 0}]},
    )
    run.notebook.apply(
        "search_web",
        {
            "data": [
                {
                    "title": "Useful source",
                    "url": "https://example.test/source",
                    "snippet": "Useful evidence.",
                    "source_kind": "web_search_result",
                }
            ]
        },
    )
    run.notebook.set_summary("Previously compacted evidence.")
    prompts = []

    async def capture_summary(**kwargs):
        prompts.append(kwargs["user"])
        return "Fallback answer."

    llm.generate_text = capture_summary
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    event = await executor._fallback()

    assert event["data"]["content"] == "Fallback answer."
    assert prompts
    prompt = prompts[0]
    assert "RUN NOTEBOOK" in prompt
    assert "Summary: Previously compacted evidence." in prompt
    assert "Found clue" in prompt
    assert "Ada -> Knoggin" in prompt
    assert "Useful source" in prompt
    assert "discovery snippet: Useful evidence." in prompt


@pytest.mark.no_network
async def test_executor_reports_the_notebook_owned_bounded_token_count():
    llm = ScriptedLLM([])
    run = make_run()
    run.notebook.apply(
        "search_knowledge_messages",
        {"data": [{"id": "m1", "message": "A retained message"}]},
    )
    run.notebook.apply(
        "search_knowledge_entities",
        {"data": [{"id": "p1", "canonical_name": "Ada"}]},
    )
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    generation = run.notebook.generation
    executor._refresh_evidence_token_count()

    assert build_evidence_context(run) == run.notebook.render()
    assert run.evidence_token_count == llm.count_tokens(build_evidence_context(run))
    assert run.notebook.generation == generation


@pytest.mark.no_network
async def test_executor_loop_normalizes_tool_exceptions(
    monkeypatch,
):
    run = make_run(limits=AgentRunLimits(max_calls=3))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace())
    calls = []

    async def fake_execute(_tools, name, _args):
        calls.append(name)
        if name == "search_knowledge_messages":
            raise RuntimeError("backend exploded")
        return {"data": [{"id": "ok", "message": "usable"}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", fake_execute)

    results = []
    events = [
        event
        async for event in executor._execute_tools(
            [ToolCall("search_knowledge_entities", {"query": "Ada"}, call_id="ok")],
            results,
        )
    ]

    assert calls == ["search_knowledge_entities"]
    assert [event["event"] for event in events] == ["tool_start", "tool_end"]
    assert results[-1]["result"]["data"] == [{"id": "ok", "message": "usable"}]
    assert run.call_count == 1

    error_results = []
    error_events = [
        event
        async for event in executor._execute_tools(
            [ToolCall("search_knowledge_messages", {"query": "explode"}, call_id="err")],
            error_results,
        )
    ]
    assert error_events[-1]["event"] == "tool_error"
    assert error_events[-1]["data"]["error"] == "Internal tool failure"
    assert run.consecutive_errors == 1


@pytest.mark.no_network
async def test_executor_loop_timeout_keeps_run_scoped_tool_references(
    monkeypatch,
):
    run = make_run(limits=AgentRunLimits(tool_timeout=0.01))
    run.short_uuid_references["entity_2"] = "run-actual-2"
    tools = SimpleNamespace(short_uuid_references={"entity_1": "actual-1"})
    executor = AgentExecutor(run, ScriptedLLM([]), tools)
    assert tools.short_uuid_references is run.short_uuid_references

    async def slow_execute(*_args):
        await asyncio.sleep(1)
        return {"data": []}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", slow_execute)

    events = [
        event
        async for event in executor._execute_tools(
            [ToolCall("search_knowledge_messages", {"query": "slow"}, call_id="slow")],
            [],
        )
    ]

    assert events[-1]["event"] == "tool_error"
    assert "timed out" in events[-1]["data"]["error"]
    assert run.consecutive_errors == 1
    assert tools.short_uuid_references == {"entity_2": "run-actual-2"}


@pytest.mark.no_network
async def test_executor_cancellation_keeps_run_scoped_tool_references(monkeypatch):
    started = asyncio.Event()
    run = make_run()
    run.short_uuid_references["entity_2"] = "run-actual-2"
    tools = SimpleNamespace(short_uuid_references={"entity_1": "actual-1"})
    executor = AgentExecutor(run, ScriptedLLM([]), tools)
    assert tools.short_uuid_references is run.short_uuid_references

    async def blocking_execute(*_args):
        started.set()
        await asyncio.Event().wait()

    async def consume():
        return [
            event
            async for event in executor._execute_tools(
                [ToolCall("search_knowledge_messages", {"query": "cancel"}, call_id="cancel")],
                [],
            )
        ]

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", blocking_execute)
    task = asyncio.create_task(consume())
    await started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert tools.short_uuid_references == {"entity_2": "run-actual-2"}
    assert run.call_count == 1


@pytest.mark.no_network
async def test_executor_generator_closure_releases_model_only_state():
    gate = asyncio.Event()

    class BlockingLLM(ScriptedLLM):
        async def stream_with_tools(self, **kwargs):
            self.calls.append(kwargs)
            yield {"event": "token", "data": {"content": "thinking"}}
            await gate.wait()

    run = make_run()
    executor = AgentExecutor(
        run,
        BlockingLLM([]),
        SimpleNamespace(document_service=None),
    )
    stream = executor.execute()

    first = await anext(stream)
    assert first["event"] == "token"
    await stream.aclose()

    assert run.released is True
    assert run.short_uuid_references == {}


@pytest.mark.no_network
async def test_executor_provider_failure_reaches_terminal_error_and_releases():
    class FailingLLM(ScriptedLLM):
        async def stream_with_tools(self, **kwargs):
            self.calls.append(kwargs)
            raise LLMProviderError("provider unavailable")
            yield  # pragma: no cover

    run = make_run(limits=AgentRunLimits(max_attempts=3, max_consecutive_errors=1))
    executor = AgentExecutor(
        run,
        FailingLLM([]),
        SimpleNamespace(document_service=None),
    )

    events = [event async for event in executor.execute()]

    assert events[-1]["event"] == "error"
    assert events[-1]["data"]["message"] == (
        "The agent couldn't complete this request. Please try again."
    )
    assert run.sealed is True
    assert run.released is True


@pytest.mark.no_network
async def test_executor_budget_exhaustion_is_terminal_without_step_retries():
    class BudgetExhaustedLLM(ScriptedLLM):
        async def stream_with_tools(self, **kwargs):
            self.calls.append(kwargs)
            raise LLMBudgetExceededError("private budget details")
            yield  # pragma: no cover

    llm = BudgetExhaustedLLM([])
    run = make_run(limits=AgentRunLimits(max_attempts=3, max_consecutive_errors=3))
    executor = AgentExecutor(
        run,
        llm,
        SimpleNamespace(document_service=None),
    )

    events = [event async for event in executor.execute()]

    assert len(llm.calls) == 1
    assert events[-1] == {
        "event": "error",
        "data": {
            "message": "The agent couldn't complete this request. Please try again.",
            "code": "llm_budget_exhausted",
            "retryable": False,
        },
    }
    assert run.sealed is True
    assert run.released is True


@pytest.mark.no_network
async def test_executor_no_response_terminal_state_emits_error():
    llm = ScriptedLLM(
        [
            [
                {"event": "token", "data": {"content": "not enough"}},
                completed_event(),
            ]
        ]
    )
    run = make_run(limits=AgentRunLimits(max_attempts=1))
    executor = AgentExecutor(
        run,
        llm,
        SimpleNamespace(document_service=None),
    )

    events = [event async for event in executor.execute()]

    assert events[-1]["event"] == "error"
    assert events[-1]["data"]["message"] == (
        "The agent couldn't complete this request. Please try again."
    )
    assert run.final_content is None
    assert run.sealed is True
    assert run.released is True


@pytest.mark.no_network
async def test_parallel_safe_reads_overlap_and_preserve_request_order(monkeypatch):
    run = make_run(limits=AgentRunLimits(max_attempts=1, max_calls=4))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))
    entered = 0
    both_entered = asyncio.Event()
    release = asyncio.Event()

    async def controlled_read(_tools, name, args):
        nonlocal entered
        entered += 1
        if entered == 2:
            both_entered.set()
        await release.wait()
        return {"data": [{"id": args["query"], "message": name}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", controlled_read)
    results = []
    events = []

    async def consume():
        async for event in executor._execute_tools(
            [
                ToolCall("search_knowledge_messages", {"query": "first"}, call_id="first-call"),
                ToolCall("search_knowledge_messages", {"query": "second"}, call_id="second-call"),
            ],
            results,
        ):
            events.append(event)

    task = asyncio.create_task(consume())
    await asyncio.wait_for(both_entered.wait(), timeout=1)
    release.set()
    await task

    assert [event["data"]["call_id"] for event in events] == [
        "first-call",
        "second-call",
        "first-call",
        "second-call",
    ]
    assert [result["result"]["data"][0]["id"] for result in results] == [
        "first",
        "second",
    ]


@pytest.mark.no_network
async def test_one_parallel_read_failure_keeps_sibling_success(monkeypatch):
    run = make_run(limits=AgentRunLimits(max_attempts=1, max_calls=4))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))

    async def mixed_result(_tools, _name, args):
        if args["query"] == "broken":
            raise ToolExecutionError("search_knowledge_messages", "one read failed")
        return {"data": [{"id": "kept", "message": "usable"}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", mixed_result)
    results = []
    events = [
        event
        async for event in executor._execute_tools(
            [
                ToolCall("search_knowledge_messages", {"query": "broken"}, call_id="bad"),
                ToolCall("search_knowledge_messages", {"query": "working"}, call_id="good"),
            ],
            results,
        )
    ]

    assert [event["event"] for event in events] == [
        "tool_start",
        "tool_start",
        "tool_error",
        "tool_end",
    ]
    assert results[0]["error"] == (
        "Tool 'search_knowledge_messages' failed: one read failed"
    )
    assert results[1]["result"]["data"][0]["id"] == "kept"


@pytest.mark.no_network
@pytest.mark.parametrize(
    ("failure", "expected_error", "expected_code", "retryable"),
    [
        (TimeoutError(), "Tool execution timed out", "tool_failed", True),
        (RuntimeError("private failure"), "Internal tool failure", "tool_failed", False),
        (
            WorkspaceConflictError("stale hash"),
            "Workspace changed before the operation could be applied",
            "workspace_conflict",
            False,
        ),
    ],
)
async def test_parallel_read_normalizes_timeout_and_internal_failures(
    monkeypatch, failure, expected_error, expected_code, retryable
):
    run = make_run(limits=AgentRunLimits(max_attempts=1, max_calls=4))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))

    async def mixed_result(_tools, _name, args):
        if args["query"] == "broken":
            raise failure
        return {"data": [{"id": "kept", "message": "usable"}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", mixed_result)
    results = []
    events = [
        event
        async for event in executor._execute_tools(
            [
                ToolCall("search_knowledge_messages", {"query": "broken"}, call_id="bad"),
                ToolCall("search_knowledge_messages", {"query": "working"}, call_id="good"),
            ],
            results,
        )
    ]

    assert events[2]["event"] == "tool_error"
    assert events[2]["data"]["error"].startswith(expected_error)
    assert events[2]["data"]["code"] == expected_code
    assert events[2]["data"]["retryable"] is retryable
    assert results[1]["result"]["data"][0]["id"] == "kept"


@pytest.mark.no_network
@pytest.mark.parametrize(
    "calls",
    [
        [ToolCall("edit_agent_brain", {"section": "Project Context"}, call_id="bad")],
        [
            ToolCall("search_knowledge_messages", {"query": "broken"}, call_id="bad"),
            ToolCall("search_knowledge_messages", {"query": "working"}, call_id="ok"),
        ],
    ],
    ids=["sequential", "parallel"],
)
async def test_brain_conflict_tells_the_model_how_to_recover(monkeypatch, calls):
    run = make_run(limits=AgentRunLimits(max_attempts=1, max_calls=4))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))
    run.record_tool_call("read_agent_brain", {})

    async def conflicting(_tools, _name, args):
        if args.get("query") != "working":
            raise AgentBrainConflictError(
                "Brain changed since it was read. Read it again.",
                current_revision=7,
            )
        return {"data": [{"id": "kept", "message": "usable"}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", conflicting)
    results = []
    events = [event async for event in executor._execute_tools(calls, results)]

    error_event = next(event for event in events if event["event"] == "tool_error")
    assert error_event["data"]["error"] == (
        "Brain changed before the operation could be applied"
    )
    assert error_event["data"]["code"] == "workspace_conflict"
    model_error = (
        "Brain changed since it was read. Read it again. Current revision: 7."
    )
    assert results[0]["error"] == model_error
    if len(calls) == 1:
        # In the parallel batch, the later successful call clears it.
        assert run.last_error == model_error
    # The re-read the message asks for is not skipped as a duplicate.
    assert not run.is_duplicate("read_agent_brain", {})


@pytest.mark.no_network
async def test_brain_conflict_without_a_revision_keeps_its_message(monkeypatch):
    run = make_run(limits=AgentRunLimits(max_attempts=1, max_calls=4))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))

    async def conflicting(_tools, _name, _args):
        raise AgentBrainConflictError("Brain changed.", current_revision=None)

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", conflicting)
    results = []
    _ = [
        event
        async for event in executor._execute_tools(
            [ToolCall("edit_agent_brain", {"section": "x"}, call_id="bad")],
            results,
        )
    ]

    assert results[0]["error"] == "Brain changed."


@pytest.mark.no_network
async def test_file_conflict_keeps_the_generic_model_error(monkeypatch):
    run = make_run(limits=AgentRunLimits(max_attempts=1, max_calls=4))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))
    run.record_tool_call("read_agent_brain", {})

    async def conflicting(_tools, _name, _args):
        raise WorkspaceConflictError(
            "private path details", details={"current_revision": 7}
        )

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", conflicting)
    results = []
    _ = [
        event
        async for event in executor._execute_tools(
            [ToolCall("write_project_file", {"path": "a.md"}, call_id="bad")],
            results,
        )
    ]

    generic = "Workspace changed before the operation could be applied"
    assert results[0]["error"] == generic
    assert run.last_error == generic
    assert run.is_duplicate("read_agent_brain", {})


@pytest.mark.no_network
async def test_parallel_local_reference_failure_emits_the_same_diagnostic(monkeypatch):
    run = make_run(limits=AgentRunLimits(max_attempts=1, max_calls=4))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))
    diagnostics = []

    async def mixed_result(_tools, _name, args):
        if args["query"] == "broken":
            raise ToolExecutionError(
                "search_knowledge_messages",
                "Unknown local ID for this LLM call.",
                details={"reason": "local_reference_invalid"},
            )
        return {"data": [{"id": "kept", "message": "usable"}]}

    async def capture_emit(*args, **kwargs):
        diagnostics.append((args, kwargs))

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", mixed_result)
    monkeypatch.setattr("core.agent.executor.emit", capture_emit)
    monkeypatch.setattr("core.agent.executor_tools.emit", capture_emit)
    events = [
        event
        async for event in executor._execute_tools(
            [
                ToolCall("search_knowledge_messages", {"query": "broken"}, call_id="bad"),
                ToolCall("search_knowledge_messages", {"query": "working"}, call_id="good"),
            ],
            [],
        )
    ]

    assert events[2]["data"]["code"] == "tool_failed"
    assert diagnostics[0][0][2] == "local_reference_resolution_failed"
    assert diagnostics[0][0][3]["reference_type"] == "tool_argument"


@pytest.mark.no_network
async def test_parallel_read_reports_notebook_capacity_rejection(monkeypatch):
    run = make_run(
        limits=AgentRunLimits(
            max_attempts=1,
            max_calls=4,
            max_accumulated_messages=1,
        )
    )
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))

    async def result_for_query(_tools, name, args):
        return {
            "data": [
                {"id": query, "message": name} for query in args["query"].split(",")
            ]
        }

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", result_for_query)
    results = []
    events = [
        event
        async for event in executor._execute_tools(
            [
                ToolCall("search_knowledge_messages", {"query": "first"}, call_id="first"),
                ToolCall(
                    "search_knowledge_messages",
                    {"query": "second,third"},
                    call_id="second",
                ),
            ],
            results,
        )
    ]

    assert events[-1]["event"] == "tool_end"
    assert "exceeds the evidence capacity" in events[-1]["data"]["result"]
    admission = results[-1]["result"]["notebook_admission"]
    assert admission["accepted"] is False
    assert admission["reason"] == "capacity"
    assert [item["id"] for item in run.notebook.section_items("messages")] == [
        "first"
    ]


@pytest.mark.no_network
async def test_parallel_batch_cancellation_awaits_every_child(monkeypatch):
    run = make_run(limits=AgentRunLimits(max_attempts=1, max_calls=4))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))
    entered = asyncio.Event()
    active = 0
    finished = 0

    async def blocked_read(_tools, _name, _args):
        nonlocal active, finished
        active += 1
        if active == 2:
            entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            finished += 1

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", blocked_read)

    async def consume():
        async for _ in executor._execute_tools(
            [
                ToolCall("search_knowledge_messages", {"query": "first"}, call_id="first"),
                ToolCall("search_knowledge_messages", {"query": "second"}, call_id="second"),
            ],
            [],
        ):
            pass

    task = asyncio.create_task(consume())
    await asyncio.wait_for(entered.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert finished == 2


@pytest.mark.no_network
async def test_parallel_batch_propagates_process_level_failures_and_cleans_up(
    monkeypatch,
):
    class FatalToolFailure(BaseException):
        pass

    run = make_run(limits=AgentRunLimits(max_attempts=1, max_calls=4))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace(document_service=None))
    sibling_started = asyncio.Event()
    release_failure = asyncio.Event()
    sibling_finished = False

    async def fatal_and_blocked(_tools, _name, args):
        nonlocal sibling_finished
        if args["query"] == "fatal":
            await sibling_started.wait()
            await release_failure.wait()
            raise FatalToolFailure()
        sibling_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            sibling_finished = True

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", fatal_and_blocked)

    async def consume():
        async for _ in executor._execute_tools(
            [
                ToolCall("search_knowledge_messages", {"query": "fatal"}, call_id="fatal"),
                ToolCall("search_knowledge_messages", {"query": "blocked"}, call_id="blocked"),
            ],
            [],
        ):
            pass

    task = asyncio.create_task(consume())
    await asyncio.wait_for(sibling_started.wait(), timeout=1)
    release_failure.set()
    with pytest.raises(FatalToolFailure):
        await task

    assert sibling_finished is True


@pytest.mark.no_network
async def test_feedback_errors_reach_the_model_without_ending_the_run(monkeypatch):
    run = make_run(limits=AgentRunLimits(max_consecutive_errors=1))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace())

    async def reject(_tools, name, _args):
        raise ToolExecutionError(name, "The quote for WR1 is not in what was read from it", {"nonfatal": True})

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", reject)
    results = []
    events = [
        event
        async for event in executor._execute_tools(
            [ToolCall("search_knowledge_messages", {"query": "q"}, call_id="c1")],
            results,
        )
    ]

    assert events[-1]["event"] == "tool_error"
    assert "not in what was read" in results[-1]["error"]
    assert run.consecutive_errors == 0
    assert "not in what was read" in run.last_error


@pytest.mark.no_network
async def test_events_a_tool_sends_while_running_reach_the_run_stream(monkeypatch):
    from core.agent.tool_events import emit_tool_event

    run = make_run(limits=AgentRunLimits(max_calls=3))
    executor = AgentExecutor(run, ScriptedLLM([]), SimpleNamespace())

    async def fake_execute(_tools, name, _args):
        emit_tool_event("command_output", {"text": "building..."})
        return {"data": [{"id": "ok", "message": "done"}]}

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", fake_execute)

    events = [
        event
        async for event in executor._execute_tools(
            [ToolCall("search_knowledge_entities", {"query": "Ada"}, call_id="c1")], []
        )
    ]

    assert [event["event"] for event in events] == ["tool_start", "command_output", "tool_end"]
    assert events[1]["data"] == {
        "text": "building...", "call_id": "c1", "tool": "search_knowledge_entities",
    }


@pytest.mark.no_network
@pytest.mark.parametrize("raised", [True, False])
async def test_an_unconfigured_model_ends_the_run_without_step_retries(raised):
    # A missing API key, or a spending cap with no price for the model, cannot
    # be fixed by trying the step again.
    class UnconfiguredLLM(ScriptedLLM):
        async def stream_with_tools(self, **kwargs):
            self.calls.append(kwargs)
            if raised:
                raise ConfigurationError("no price for model 'a'")
            yield {"event": "step_error", "data": {
                "kind": "provider", "message": "no price for model 'a'",
                "code": "model_not_configured", "retryable": False,
            }}

    llm = UnconfiguredLLM([])
    run = make_run(limits=AgentRunLimits(max_attempts=3, max_consecutive_errors=3))
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))

    events = [event async for event in executor.execute()]

    assert len(llm.calls) == 1
    assert events[-1] == {
        "event": "error",
        "data": {
            "message": "The agent couldn't complete this request. Please try again.",
            "code": "model_not_configured",
            "retryable": False,
        },
    }
    assert run.sealed is True


class RecordingCapture:
    """Stands in for RunCapture, keeping what the executor records."""

    def __init__(self):
        self.inputs = None
        self.events = []
        self.briefings = []
        self.finished = None

    async def start(self, inputs):
        self.inputs = inputs

    def briefing(self, *texts):
        self.briefings.append(texts)

    def record(self, kind, payload):
        self.events.append((kind, deepcopy(payload)))

    async def finish(self, status, outcome):
        self.finished = (status, outcome)


@pytest.mark.no_network
async def test_a_captured_run_keeps_its_inputs_steps_and_exact_tool_results(monkeypatch):
    llm = ScriptedLLM(
        [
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
            [  # the synthesis step that polishes the submitted answer
                tool_call_event("submit_answer", '{"content": "It changed."}', "submit-2"),
                completed_event(),
            ],
        ]
    )
    run = make_run(limits=AgentRunLimits(max_attempts=3, max_calls=3))
    capture = RecordingCapture()
    executor = AgentExecutor(
        run, llm, SimpleNamespace(document_service=None), capture=capture,
    )
    raw = {"data": [{"id": "message-1", "message": "Profile changed", "score": 0.9}]}

    async def evidence_result(*_args):
        return raw

    monkeypatch.setattr("core.agent.executor_tools.execute_tool", evidence_result)

    events = [event async for event in executor.execute()]

    assert events[-1]["event"] == "response"
    assert capture.inputs["question"] == "What changed?"
    assert capture.inputs["model"] == "architect"
    kinds = [kind for kind, _ in capture.events]
    assert kinds[:4] == ["step", "step_output", "tool_result", "step"]
    step = capture.events[0][1]
    assert step["phase"] == "PLAN" and step["reasoning"] == "high"
    assert "search_knowledge_messages" in step["tools"]
    output = capture.events[1][1]
    assert output["calls"][0]["name"] == "search_knowledge_messages"
    assert output["usage"]["prompt_tokens"] == 3
    assert set(output["prompt_tokens"]) == {
        "system_stable", "system_project", "user", "tool_schemas",
    }
    tool = capture.events[2][1]
    assert tool == {
        "call_id": "search-1", "tool": "search_knowledge_messages",
        "args": {"query": "profile", "limit": 3}, "result": raw, "admitted": True,
    }
    synthesis = [payload for kind, payload in capture.events if kind == "step"][-1]
    assert synthesis["phase"] == "SYNTHESIZE" and synthesis["synthesis"] is True
    assert capture.events[-1][0] == "step_output"  # the last step's output is kept
    status, outcome = capture.finished
    assert status == "answered"
    assert outcome["final_content"] == "It changed."


@pytest.mark.no_network
async def test_a_community_run_is_not_captured():
    run = make_run()
    run.is_community = True
    capture = RecordingCapture()
    executor = AgentExecutor(
        run, ScriptedLLM([]), SimpleNamespace(document_service=None), capture=capture,
    )

    assert executor._capture is None


@pytest.mark.no_network
async def test_a_run_without_a_timezone_tells_time_on_the_users_clock(monkeypatch):
    from zoneinfo import ZoneInfo

    llm = ScriptedLLM(
        [[tool_call_event("submit_answer", '{"content": "Hi."}', "submit-1"), completed_event()]]
    )
    run = make_run(user_query="Hey")
    executor = AgentExecutor(run, llm, SimpleNamespace(document_service=None))
    install_counted_project_briefing(monkeypatch, executor)
    monkeypatch.setattr(
        "core.agent.executor.user_zone", lambda: ZoneInfo("America/New_York")
    )

    events = [event async for event in executor._execute_run()]

    assert events[-1]["event"] == "response"
    assert run.time_zone == ZoneInfo("America/New_York")
    assert any(
        marker in llm.calls[0]["user"] + system_text(llm.calls[0]["system"])
        for marker in (" EST", " EDT")
    )
