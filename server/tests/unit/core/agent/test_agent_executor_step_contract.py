import asyncio
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from common.conf.domain_config import DomainConfig
from common.exceptions import (
    LLMBudgetExceededError,
    LLMProviderError,
    LLMResponseError,
    StorageReadError,
)
from common.schema.agent.research import resolve_research_profile
from common.schema.agent.settings import PromptMemoryBudget
from common.schema.artifacts import ArtifactDraft, MarkdownArtifactBlock
from common.schema.context import (
    AssertionKind,
    ContextBlockRecord,
    ContextBlockSupportRecord,
    ContextRevisionOrigin,
    ContextSnapshot,
    ContextSupportKind,
)
from core.agent.executor import AgentExecutor, _AgentPhase, _ToolCall
from core.agent.executor import _ToolCall as ToolCall
from core.agent.prompt_budget import token_count
from core.agent.run import AgentIdentity, AgentRun, AgentRunLimits
from infrastructure.llm_client import system_text


class StreamingLLM:
    agent_model = "architect-model"
    extraction_model = "librarian-model"
    small_model = "clerk"

    def __init__(self, chunks=None, *, raises=None):
        self.chunks = chunks or []
        self.raises = raises
        self.calls = []

    async def generate_text(self, system, user, **kwargs):
        self.calls.append({"system": system, "user": user, **kwargs})
        return "summary"

    async def stream_with_tools(self, **kwargs):
        # Record the joined system prompt; the executor sends cacheable parts.
        self.calls.append({**kwargs, "system": system_text(kwargs["system"])})
        if self.raises:
            raise self.raises
        for chunk in self.chunks:
            yield chunk


def make_executor(llm, *, research_profile=None):
    ctx = AgentRun.open(
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        user_query="What changed in profile behavior?",
        run_id="run-1",
        agent=AgentIdentity(
            config=SimpleNamespace(id="agent-1"),
            name="STELLA",
            persona="Careful memory assistant",
        ),
        limits=AgentRunLimits(),
        model="test-model",
        temperature=0.2,
        brain="Use citations",
        enabled_tools=["search_knowledge_messages"],
        research_profile=research_profile,
    )
    tools = SimpleNamespace(document_service=None)
    return AgentExecutor(ctx, llm, tools)


@pytest.mark.no_network
def test_prompt_assembly_bounds_all_memory_while_retaining_current_query():
    executor = make_executor(StreamingLLM())
    executor.ctx.memory_budget = PromptMemoryBudget(input_tokens=4_000)
    executor.ctx.selected_notebook = {
        "notebook_id": "notebook-1", "revision": 1, "context": "source " * 6_000,
    }
    executor.ctx.history = [
        {"role": "user", "content": "prior " * 4_000},
    ]
    system, user = executor._bounded_prompt(
        date="2026-10-26", phase=_AgentPhase.PLAN, gap_review=False,
        documents_context="", document_focus_context="", project_brief="",
        project_context="project " * 5_000, runtime_instructions="",
        tool_schemas=[], last_result=None,
    )

    system = system_text(system)
    assert token_count(system, None) + token_count(user, None) + 64 <= 4_000
    assert executor.ctx.user_query in user
    assert "project" in system
    assert "prior" in user
    assert "source" in user


@pytest.mark.no_network
async def test_fallback_summary_bounds_accumulated_evidence(monkeypatch):
    llm = StreamingLLM()
    executor = make_executor(llm)
    executor.ctx.memory_budget = PromptMemoryBudget(input_tokens=4_000)
    executor.ctx.user_query = "Explain the finding"
    monkeypatch.setattr("core.agent.executor.build_evidence_context", lambda _ctx: "evidence " * 8_000)
    monkeypatch.setattr("core.agent.executor_context.build_evidence_context", lambda _ctx: "evidence " * 8_000)

    assert await executor._generate_fallback_summary() == "summary"
    call = llm.calls[0]
    assert token_count(call["system"], None) + token_count(call["user"], None) + 64 <= 4_000


@pytest.mark.no_network
async def test_executor_loads_missing_or_unreadable_project_brief_non_fatally():
    executor = make_executor(StreamingLLM())
    assert await executor._load_project_brief() == ""

    async def fail_reader():
        raise RuntimeError("workspace unavailable")

    executor.tools.document_service = SimpleNamespace(read_project_brief=fail_reader)
    # The loader reports the failure; the briefing step keeps the run going.
    with pytest.raises(RuntimeError):
        await executor._load_project_brief()
    assert await executor._ensure_project_briefing() == ("", "", "")


@pytest.mark.no_network
async def test_executor_loads_user_owned_project_brief_directly():
    executor = make_executor(StreamingLLM())

    async def read_context():
        return "# Project\nUse the repository conventions."

    executor.tools.document_service = SimpleNamespace(read_project_brief=read_context)
    assert await executor._load_project_brief() == (
        "# Project\nUse the repository conventions."
    )


@pytest.mark.no_network
async def test_executor_renders_current_context_through_the_knowledge_store():
    executor = make_executor(StreamingLLM())
    revision_id = uuid4()
    block = ContextBlockRecord(
        block_id=uuid4(),
        project_id="project-1",
        section_key="current_state",
        markdown="The semantic owner is project-scoped.",
        content_hash="a" * 64,
        assertion_kind=AssertionKind.USER_ASSERTED,
    )
    snapshot = ContextSnapshot(
        revision_id=revision_id,
        project_id="project-1",
        revision_number=1,
        origin=ContextRevisionOrigin.CONVERSATION,
        domain_version=1,
        content_hash="b" * 64,
        blocks=[block],
    )

    class Reader:
        async def get_current_project_context_revision(self, **kwargs):
            assert kwargs == {"user_name": "ada", "project_id": "project-1"}
            return SimpleNamespace(revision_id=revision_id)

        async def get_project_context_snapshot(self, value, **kwargs):
            assert value == revision_id
            assert kwargs == {"user_name": "ada", "project_id": "project-1"}
            return snapshot

        async def get_project_context_block_supports(self, block_ids, **kwargs):
            assert block_ids == [block.block_id]
            assert kwargs == {"user_name": "ada", "project_id": "project-1"}
            return {
                block.block_id: (
                    ContextBlockSupportRecord(
                        block_id=block.block_id,
                        project_id="project-1",
                        message_id=17,
                        session_id="session-1",
                        support_kind=ContextSupportKind.USER_MESSAGE,
                    ),
                )
            }

    async def projection_is_not_an_authoritative_read():
        raise AssertionError("CONTEXT.md projection must not be read by the agent")

    executor.tools.knowledge_store = Reader()
    executor.tools.compiled_domain = DomainConfig.from_mapping({"version": 1}).compile()
    executor.tools.document_service = SimpleNamespace(
        read_project_brief=projection_is_not_an_authoritative_read
    )

    rendered = await executor._load_project_context()

    assert "# Project Context" in rendered
    assert "The semantic owner is project-scoped." in rendered
    assert "C1 [user_asserted; support: M1]" in rendered


@pytest.mark.no_network
async def test_executor_propagates_canonical_context_storage_failure():
    executor = make_executor(StreamingLLM())
    executor.tools.compiled_domain = DomainConfig.from_mapping({"version": 1}).compile()

    class Store:
        async def get_current_project_context_revision(self, **_kwargs):
            raise StorageReadError("get_current_revision")

    executor.tools.knowledge_store = Store()

    with pytest.raises(StorageReadError):
        await executor._load_project_context()


@pytest.mark.no_network
async def test_step_forwards_standard_stream_events(monkeypatch):
    chunks = [
        {"event": "token", "data": {"content": "I should search first. "}},
        {"event": "thinking", "data": {"content": "Need direct evidence"}},
        {
            "event": "tool_calls",
            "data": {
                "content": "Authoritative tool reasoning.",
                "calls": [
                    {
                        "name": "search_knowledge_messages",
                        "arguments": '{"query": "profile behavior", "limit": 3}',
                        "id": "call-1",
                    },
                    {
                        "name": "get_entity_recent_activity",
                        "arguments": '{"entity_name": "Knoggin", "hours": "24",}',
                        "id": "call-2",
                    },
                ],
            },
        },
        {
            "event": "step_completed",
            "data": {
                "content": "Authoritative tool reasoning.",
                "usage": {
                    "prompt_tokens": 10,
                    "completion_tokens": 5,
                    "total_tokens": 15,
                    "approximate": False,
                },
            },
        },
    ]
    llm = StreamingLLM(chunks)
    prompt_calls = []

    def fake_agent_prompt(*args, **kwargs):
        prompt_calls.append((args, kwargs))
        return ("SYSTEM PROMPT", "", "")

    monkeypatch.setattr(
        "core.agent.executor_context.get_agent_prompt_parts",
        fake_agent_prompt,
    )
    executor = make_executor(llm)

    events = [
        event
        async for event in executor._step(
            date="2026-02-03 04:05 UTC",
            model="test-model",
            reasoning="high",
            phase="PLAN",
            documents_context="- file.md",
            document_focus_context="",
            last_result=None,
        )
    ]

    assert events[0] == {
        "event": "token",
        "data": {"content": "I should search first. "},
    }
    assert events[1] == {
        "event": "thinking",
        "data": {"content": "Need direct evidence"},
    }
    assert events[2] == chunks[2]
    assert events[3] == chunks[3]

    calls = executor._parse_tool_calls(
        events[2]["data"]["calls"],
        events[2]["data"]["content"],
    )
    assert [call.name for call in calls] == ["search_knowledge_messages", "get_entity_recent_activity"]
    assert calls[0].args == {"query": "profile behavior", "limit": 3}
    assert calls[0].thinking == "Authoritative tool reasoning."
    assert calls[0].call_id == "call-1"
    assert calls[1].args == {"entity_name": "Knoggin", "hours": "24"}

    llm_call = llm.calls[0]
    assert llm_call["system"] == "SYSTEM PROMPT"
    assert llm_call["model"] == "test-model"
    assert llm_call["temperature"] == 0.2
    assert llm_call["reasoning"] == "high"
    tool_names = [schema["function"]["name"] for schema in llm_call["tools"]]
    assert "search_knowledge_messages" in tool_names
    assert "submit_answer" in tool_names
    assert "search_knowledge_entities" not in tool_names

    _, prompt_kwargs = prompt_calls[0]
    assert prompt_kwargs["documents_context"] == "- file.md"
    assert prompt_kwargs["agent_brain"] == "Use citations"
    assert prompt_kwargs["phase"] == "PLAN"
    assert prompt_kwargs["research_profile"].mode == "normal"


@pytest.mark.no_network
async def test_step_forwards_selected_research_profile_to_prompt(monkeypatch):
    llm = StreamingLLM(
        [
            {
                "event": "tool_calls",
                "data": {
                    "content": "Research first.",
                    "calls": [
                        {
                            "name": "search_knowledge_messages",
                            "arguments": '{"query": "profile"}',
                            "id": "research-call",
                        }
                    ],
                },
            },
            {
                "event": "step_completed",
                "data": {
                    "usage": {
                        "prompt_tokens": 1,
                        "completion_tokens": 1,
                        "total_tokens": 2,
                        "approximate": False,
                    }
                },
            },
        ]
    )
    prompt_kwargs = {}

    def fake_agent_prompt(**kwargs):
        prompt_kwargs.update(kwargs)
        return ("SYSTEM PROMPT", "", "")

    monkeypatch.setattr(
        "core.agent.executor_context.get_agent_prompt_parts",
        fake_agent_prompt,
    )
    executor = make_executor(
        llm,
        research_profile=resolve_research_profile("deep_research"),
    )

    _ = [
        event
        async for event in executor._step(
            date="2026-02-03 04:05 UTC",
            model="test-model",
            reasoning="high",
            phase="PLAN",
            documents_context="",
            document_focus_context="",
            last_result=None,
        )
    ]

    assert prompt_kwargs["research_profile"].mode == "deep_research"


@pytest.mark.no_network
async def test_step_marks_invalid_arguments_without_retaining_raw_input():
    executor = make_executor(StreamingLLM())
    tool_call = executor._parse_tool_calls(
        [
            {
                "name": "search_knowledge_messages",
                "arguments": "{not json",
                "id": "call-bad",
            }
        ],
        "",
    )[0]

    assert tool_call.args["_parse_error"] is True
    assert tool_call.args == {"_parse_error": True}


@pytest.mark.no_network
@pytest.mark.parametrize(
    ("phase", "tool_call", "expected_error"),
    [
        (
            _AgentPhase.PLAN,
            ToolCall("search_knowledge_messages", {"query": "profile"}),
            None,
        ),
        (
            _AgentPhase.SYNTHESIZE,
            ToolCall("submit_answer", {"content": "Final answer."}),
            None,
        ),
        (
            _AgentPhase.SYNTHESIZE,
            ToolCall("search_knowledge_messages", {"query": "profile"}),
            "Returned tool is not allowed during SYNTHESIZE.",
        ),
        (
            _AgentPhase.PLAN,
            ToolCall("not_a_tool", {}),
            "Returned tool is not allowed during PLAN.",
        ),
        (
            _AgentPhase.PLAN,
            ToolCall("search_knowledge_messages", {"_parse_error": True}),
            "Returned tool call contains invalid arguments.",
        ),
    ],
)
def test_executor_validates_returned_calls_against_current_phase(
    phase,
    tool_call,
    expected_error,
):
    executor = make_executor(StreamingLLM())

    assert executor._validate_tool_call_batch([tool_call], phase) == expected_error


@pytest.mark.no_network
@pytest.mark.parametrize(
    "tool_calls",
    [
        [
            ToolCall("submit_answer", {"content": "Final answer."}),
            ToolCall("search_knowledge_messages", {"query": "profile"}),
        ],
        [
            ToolCall("submit_answer", {"content": "Final answer."}),
            ToolCall("request_clarification", {"question": "Which profile?"}),
        ],
        [
            ToolCall("submit_answer", {"content": "Final answer."}),
            ToolCall("submit_answer", {"content": "Another answer."}),
        ],
    ],
)
def test_executor_requires_terminal_protocol_calls_to_be_exclusive(tool_calls):
    executor = make_executor(StreamingLLM())

    assert (
        executor._validate_tool_call_batch(tool_calls, _AgentPhase.PLAN)
        == "Terminal protocol tools must be called alone."
    )


@pytest.mark.no_network
def test_executor_rejects_duplicate_tool_call_correlation_ids():
    executor = make_executor(StreamingLLM())
    tool_calls = [
        ToolCall(
            "search_knowledge_messages",
            {"query": "first"},
            call_id="duplicate-id",
        ),
        ToolCall(
            "search_knowledge_messages",
            {"query": "second"},
            call_id="duplicate-id",
        ),
    ]

    assert executor._validate_tool_call_batch(tool_calls, _AgentPhase.PLAN) == (
        "Returned tool calls contain duplicate correlation IDs."
    )


_USAGE = {
    "prompt_tokens": 4,
    "completion_tokens": 2,
    "total_tokens": 6,
    "approximate": True,
}


async def _plain_reply_events(content: str, finish_reason: str = "stop") -> list[dict]:
    llm = StreamingLLM(
        [
            {"event": "token", "data": {"content": content}},
            {
                "event": "step_completed",
                "data": {"content": content, "usage": _USAGE, "finish_reason": finish_reason},
            },
        ]
    )
    executor = make_executor(llm)
    return [
        event
        async for event in executor._step(
            date="now",
            model="model",
            reasoning="high",
            phase="PLAN",
            documents_context="",
            document_focus_context="",
            last_result=None,
        )
    ]


@pytest.mark.no_network
async def test_plain_reply_without_tool_calls_becomes_the_submitted_answer():
    events = await _plain_reply_events("raw answer")

    calls = next(e for e in events if e["event"] == "tool_calls")["data"]["calls"]
    assert [call["name"] for call in calls] == ["submit_answer"]
    assert json.loads(calls[0]["arguments"]) == {"content": "raw answer"}
    assert events[-1]["event"] == "step_completed"


@pytest.mark.no_network
async def test_empty_reply_without_tool_calls_yields_formatting_step_error():
    events = await _plain_reply_events("   ")

    assert events[-1]["event"] == "step_error"
    assert events[-1]["data"]["kind"] == "formatting"
    assert "must either call" in events[-1]["data"]["message"]
    assert events[-1]["data"]["usage"]["approximate"] is True


@pytest.mark.no_network
async def test_step_forwards_llm_error_chunk_and_exceptions():
    chunk_error = StreamingLLM(
        [
            {
                "event": "step_error",
                "data": {"kind": "provider", "message": "provider said no"},
            }
        ]
    )
    exception_error = StreamingLLM(raises=LLMProviderError("stream broke"))

    chunk_events = [
        event
        async for event in make_executor(chunk_error)._step(
            date="now",
            model="model",
            reasoning="high",
            phase="PLAN",
            documents_context="",
            document_focus_context="",
            last_result=None,
        )
    ]
    exception_events = [
        event
        async for event in make_executor(exception_error)._step(
            date="now",
            model="model",
            reasoning="high",
            phase="PLAN",
            documents_context="",
            document_focus_context="",
            last_result=None,
        )
    ]

    assert chunk_events == [
        {
            "event": "step_error",
            "data": {"kind": "provider", "message": "provider said no"},
        }
    ]
    assert exception_events == [
        {
            "event": "step_error",
            "data": {
                "kind": "provider",
                "message": "LLM provider unavailable",
            },
        }
    ]


@pytest.mark.no_network
async def test_final_response_carries_validated_structured_artifact():
    executor = make_executor(StreamingLLM())
    artifact = ArtifactDraft(
        kind="research_brief",
        title="Brief",
        blocks=(MarkdownArtifactBlock(content="Finding"),),
    )

    event = executor._wrap_final_response(
        content="Answer",
        usage={
            "prompt_tokens": 1,
            "completion_tokens": 1,
            "total_tokens": 2,
            "approximate": False,
        },
        sources_consulted=[],
        artifact=artifact.model_dump(mode="json"),
    )

    assert event["data"]["artifact"]["kind"] == "research_brief"
    assert event["data"]["artifact"]["blocks"][0]["content"] == "Finding"


@pytest.mark.no_network
async def test_reply_cut_off_by_the_output_limit_is_reported_as_cut_off():
    events = await _plain_reply_events("", finish_reason="length")

    error = next(e for e in events if e["event"] == "step_error")["data"]
    assert error["kind"] == "truncated"
    assert "output limit" in error["message"]


@pytest.mark.no_network
async def test_text_reply_cut_off_by_the_output_limit_is_not_submitted_as_the_answer():
    events = await _plain_reply_events("The answer is", finish_reason="length")

    assert not any(e["event"] == "tool_calls" for e in events)
    error = next(e for e in events if e["event"] == "step_error")["data"]
    assert error["kind"] == "truncated"


@pytest.mark.no_network
async def test_empty_reply_that_finished_normally_is_still_a_formatting_error():
    events = await _plain_reply_events("", finish_reason="stop")

    error = next(e for e in events if e["event"] == "step_error")["data"]
    assert error["kind"] == "formatting"


@pytest.mark.no_network
async def test_failed_briefing_loader_is_not_cached_and_siblings_finish():
    executor = make_executor(StreamingLLM())
    sibling_done = []

    async def broken_brief():
        raise RuntimeError("workspace unavailable")

    async def slow_context():
        await asyncio.sleep(0.01)
        sibling_done.append(True)
        return "context"

    async def documents():
        return ""

    executor._load_project_brief = broken_brief
    executor._load_project_context = slow_context
    executor._load_documents_context = documents

    assert await executor._ensure_project_briefing() == ("", "context", "")
    assert sibling_done == [True]
    assert executor.ctx.project_briefing.needs_load is True

    async def working_brief():
        return "brief"

    executor._load_project_brief = working_brief
    assert await executor._ensure_project_briefing() == ("brief", "context", "")
    assert executor.ctx.project_briefing.needs_load is False


@pytest.mark.no_network
async def test_fallback_summary_failure_returns_none_and_success_counts_usage():
    class FailingLLM(StreamingLLM):
        async def generate_text(self, **_kwargs):
            raise LLMResponseError("empty completion")

    executor = make_executor(FailingLLM())
    executor.ctx.memory_budget = PromptMemoryBudget(input_tokens=4_000)
    assert await executor._generate_fallback_summary() is None
    assert executor.ctx.usage["total_tokens"] == 0

    executor = make_executor(StreamingLLM())
    executor.ctx.memory_budget = PromptMemoryBudget(input_tokens=4_000)
    assert await executor._generate_fallback_summary() == "summary"
    assert executor.ctx.usage["completion_tokens"] > 0
    assert executor.ctx.usage["total_tokens"] > executor.ctx.usage["completion_tokens"]
    assert executor.ctx.usage["approximate"] is True


@pytest.mark.no_network
async def test_run_with_evidence_uses_fixed_text_when_summary_call_fails():
    class FailingLLM(StreamingLLM):
        async def generate_text(self, **_kwargs):
            raise LLMBudgetExceededError("budget used")

    executor = make_executor(FailingLLM())
    executor.ctx.memory_budget = PromptMemoryBudget(input_tokens=4_000)
    executor.ctx.notebook.apply(
        "search_knowledge_messages",
        {"data": [{"id": "m1", "message": "some evidence"}]},
    )

    event = await executor._fallback()

    assert event["event"] == "response"
    assert event["data"]["content"] == "I found information but couldn't summarize it."


@pytest.mark.no_network
async def test_community_run_does_not_write_the_personal_brain(monkeypatch):
    stores = []

    class Store:
        def __init__(self, *_args, **_kwargs):
            stores.append(True)

    monkeypatch.setattr("core.agent.executor_capture.BrainStore", Store)
    monkeypatch.setattr("core.agent.executor_context.BrainStore", Store)
    executor = AgentExecutor.__new__(AgentExecutor)
    executor.tools = SimpleNamespace(postgres=object())
    executor.ctx = SimpleNamespace(
        user_name="ada", project_id="__aac__", user_message_id=None,
        is_community=True,
        agent=SimpleNamespace(config=SimpleNamespace(id="agent-1")),
    )

    await executor._record_brain_outcome()

    assert stores == []


@pytest.mark.no_network
async def test_tool_stream_is_closed_when_the_run_stops_mid_tool(monkeypatch):
    closed = []

    async def fake_stream(_calls):
        try:
            yield {"event": "command_output", "data": {}}
            await asyncio.sleep(60)
        finally:
            closed.append(True)

    monkeypatch.setattr("core.agent.executor_tools.stream_tool_calls", fake_stream)
    executor = make_executor(StreamingLLM())
    stream = executor._execute_tools_sequential(
        [_ToolCall("search_knowledge_messages", {"query": "q"}, call_id="c1")], []
    )
    assert (await anext(stream))["event"] == "tool_start"
    assert (await anext(stream))["event"] == "command_output"
    await stream.aclose()

    assert closed == [True]
