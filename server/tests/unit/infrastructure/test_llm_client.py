import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import instructor
import pytest
import tiktoken
from openai import APIConnectionError, APITimeoutError, BadRequestError
from pydantic import BaseModel

from common.exceptions import (
    ConfigurationError,
    LLMBudgetExceededError,
    LLMProviderError,
    LLMRefusalError,
    LLMResponseError,
)
from common.schema.settings import (
    LLMModelPricing,
    LLMSettings,
    LLMSpendingBudgetSettings,
)
from infrastructure.llm_client import (
    TRANSPORT_RETRIES,
    LLMService,
)


class DummyModel(BaseModel):
    name: str


async def test_jev_and_llm_use_one_spending_balance(llm_service, monkeypatch):
    from common.schema.jev import JevSettings, NoulQuestion
    from infrastructure.jev_client import JevClient, JevWorkBudget

    service, raw_client, *_ = llm_service
    await service.spending_ledger.update_settings(LLMSpendingBudgetSettings(
        fallback_pricing=LLMModelPricing(input_usd_per_million_tokens=0.042, output_usd_per_million_tokens=0),
    ))
    raw_client.chat.completions.create.return_value = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="ok"))],
        usage=SimpleNamespace(prompt_tokens=100, completion_tokens=20),
    )
    assert await service.generate_text(system="system", user="user") == "ok"
    monkeypatch.setenv("JEV_API_KEY", "fake")
    settings = JevSettings(identity_mode="observe")
    client = JevClient(settings, spending_ledger=service.spending_ledger,
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json={
            "model": "jev-1.13.0", "answers": {"support": {"type": "noul", "noul": 0.8}},
            "usage": {"input_tokens": 100, "output_tokens": 20},
        })))
    result = await client.evaluate(state="Synthetic input", questions={"support": NoulQuestion(instructions="Evidence is sufficient.")},
        capability="identity", policy=settings.capture_policy(), work_budget=JevWorkBudget(1))
    assert result.outcome == "available"
    snapshot = await service.spending_snapshot()
    assert snapshot["request_count"] == 2
    assert snapshot["spent_usd"] == pytest.approx(0.0000084)
    await client.close()


async def test_failed_client_close_retains_handle_for_retry(llm_service):
    service, raw, *_ = llm_service
    raw.close.side_effect = [RuntimeError("close failed"), None]
    with pytest.raises(RuntimeError, match="cleanup failed"):
        await service.close()
    assert raw in service._retired_clients
    await service.close()
    assert raw not in service._retired_clients
    assert raw.close.await_count == 2


async def async_chunks(*chunks):
    for chunk in chunks:
        yield chunk


def stream_chunk(*, content=None, tool_calls=None, usage=None, chunk_id="response-1"):
    choices = []
    if content is not None or tool_calls is not None:
        choices = [
            SimpleNamespace(
                delta=SimpleNamespace(
                    content=content,
                    tool_calls=tool_calls,
                    reasoning_details=None,
                )
            )
        ]
    return SimpleNamespace(id=chunk_id, choices=choices, usage=usage)


@pytest.fixture
def llm_service():
    with (
        patch("infrastructure.llm_client.instructor.from_openai") as from_openai,
        patch("infrastructure.llm_client.AsyncOpenAI") as openai,
    ):
        raw_client = MagicMock()
        raw_client.chat.completions.create = AsyncMock()
        raw_client.close = AsyncMock()
        openai.return_value = raw_client

        instructor_client = MagicMock()
        instructor_client.chat.completions.create_with_completion = AsyncMock()
        from_openai.return_value = instructor_client

        service = LLMService(
            api_key="test-key",
            agent_model="agent-v1",
            extraction_model="extract-v1",
            merge_model="merge-v1",
            base_url="https://test.com",
            trace_logger=MagicMock(),
        )
        yield service, raw_client, instructor_client, openai, from_openai


@pytest.mark.unit
@pytest.mark.no_network
async def test_generate_structured_uses_instructor_validation_retries(llm_service):
    service, _, instructor_client, _, _ = llm_service
    completion = MagicMock()
    instructor_client.chat.completions.create_with_completion.return_value = (
        DummyModel(name="test"),
        completion,
    )

    result = await service.generate_structured(
        system="System prompt",
        user="User prompt",
        response_model=DummyModel,
        temperature=0.5,
    )

    assert result.name == "test"
    kwargs = instructor_client.chat.completions.create_with_completion.call_args.kwargs
    assert kwargs["model"] == "extract-v1"
    assert kwargs["temperature"] == 0.5
    assert kwargs["response_model"] is DummyModel
    # The service owns validation retries so every provider attempt can be
    # budgeted separately.
    assert kwargs["max_retries"] == 0
    assert len(kwargs["messages"]) == 2


@pytest.mark.unit
@pytest.mark.no_network
async def test_generate_structured_classifies_provider_failure(llm_service, monkeypatch):
    service, _, instructor_client, _, _ = llm_service
    monkeypatch.setattr("infrastructure.llm_client.asyncio.sleep", AsyncMock())
    instructor_client.chat.completions.create_with_completion.side_effect = (
        APIConnectionError(request=httpx.Request("POST", "https://llm.test"))
    )

    with pytest.raises(LLMProviderError, match="provider request failed"):
        await service.generate_structured(
            response_model=DummyModel,
            system="system",
            user="user",
        )
    assert (
        instructor_client.chat.completions.create_with_completion.await_count
        == TRANSPORT_RETRIES
    )


@pytest.mark.unit
@pytest.mark.no_network
async def test_generate_structured_retries_transient_provider_failure(
    llm_service, monkeypatch
):
    service, _, instructor_client, _, _ = llm_service
    monkeypatch.setattr("infrastructure.llm_client.asyncio.sleep", AsyncMock())
    instructor_client.chat.completions.create_with_completion.side_effect = [
        APIConnectionError(request=httpx.Request("POST", "https://llm.test")),
        (DummyModel(name="recovered"), MagicMock()),
    ]

    result = await service.generate_structured(
        response_model=DummyModel, system="system", user="user",
    )

    assert result.name == "recovered"
    assert instructor_client.chat.completions.create_with_completion.await_count == 2


@pytest.mark.unit
@pytest.mark.no_network
async def test_generate_structured_does_not_retry_client_request_errors(
    llm_service, monkeypatch
):
    service, _, instructor_client, _, _ = llm_service
    monkeypatch.setattr("infrastructure.llm_client.asyncio.sleep", AsyncMock())
    request = httpx.Request("POST", "https://llm.test")
    instructor_client.chat.completions.create_with_completion.side_effect = (
        BadRequestError(
            "context too long", response=httpx.Response(400, request=request), body=None
        )
    )

    with pytest.raises(LLMProviderError):
        await service.generate_structured(
            response_model=DummyModel, system="system", user="user",
        )
    assert instructor_client.chat.completions.create_with_completion.await_count == 1


@pytest.mark.unit
@pytest.mark.no_network
async def test_generate_text_uses_raw_client_without_instructor_arguments(llm_service):
    service, raw_client, instructor_client, _, _ = llm_service
    raw_client.chat.completions.create.return_value = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="plain response"))]
    )

    result = await service.generate_text(
        system="System prompt",
        user="User prompt",
        temperature=0.2,
    )

    assert result == "plain response"
    kwargs = raw_client.chat.completions.create.call_args.kwargs
    assert kwargs["model"] == "extract-v1"
    assert kwargs["temperature"] == 0.2
    assert "max_retries" not in kwargs
    assert "response_model" not in kwargs
    instructor_client.chat.completions.create_with_completion.assert_not_called()


@pytest.mark.unit
@pytest.mark.no_network
async def test_global_spending_budget_records_usage_then_blocks_later_calls(llm_service):
    service, raw_client, _, _, _ = llm_service
    pricing = LLMModelPricing(
        input_usd_per_million_tokens=1.0,
        output_usd_per_million_tokens=1.0,
    )
    await service._spending_ledger.update_settings(
        LLMSpendingBudgetSettings(limit_usd=1.0, fallback_pricing=pricing)
    )
    raw_client.chat.completions.create.return_value = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="ok"))]
    )

    assert await service.generate_text(system="system", user="user") == "ok"

    # Same accounting period, a limit now below what was spent.
    await service._spending_ledger.update_settings(
        LLMSpendingBudgetSettings(limit_usd=0.000001, fallback_pricing=pricing)
    )
    with pytest.raises(LLMBudgetExceededError, match="budget has been reached"):
        await service.generate_text(system="system", user="user")

    snapshot = await service.spending_snapshot()
    assert snapshot["enforced"] is True
    assert snapshot["request_count"] == 1
    assert snapshot["spent_usd"] > snapshot["configured_limit_usd"]
    assert raw_client.chat.completions.create.await_count == 1


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_call_whose_estimate_cannot_fit_the_budget_is_refused_before_sending(
    llm_service,
):
    service, raw_client, _, _, _ = llm_service
    await service._spending_ledger.update_settings(
        LLMSpendingBudgetSettings(
            limit_usd=0.000001,
            fallback_pricing=LLMModelPricing(
                input_usd_per_million_tokens=1.0,
                output_usd_per_million_tokens=1.0,
            ),
        )
    )

    with pytest.raises(LLMBudgetExceededError, match="cannot cover this request"):
        await service.generate_text(system="system", user="user")
    assert raw_client.chat.completions.create.await_count == 0


@pytest.mark.unit
@pytest.mark.no_network
async def test_budgeted_call_rejects_an_unpriced_model_before_provider_request(
    llm_service,
):
    service, raw_client, _, _, _ = llm_service
    await service._spending_ledger.update_settings(
        LLMSpendingBudgetSettings(
            limit_usd=1.0,
            model_pricing={
                "agent-v1": LLMModelPricing(
                    input_usd_per_million_tokens=1.0,
                    output_usd_per_million_tokens=1.0,
                )
            },
        )
    )

    with pytest.raises(ConfigurationError, match="no price for model 'extract-v1'"):
        await service.generate_text(system="system", user="user")

    raw_client.chat.completions.create.assert_not_awaited()


@pytest.mark.unit
@pytest.mark.no_network
async def test_generate_text_retries_transport_failures_once_per_service_policy(
    llm_service,
    monkeypatch,
):
    service, raw_client, _, _, _ = llm_service
    raw_client.chat.completions.create.side_effect = RuntimeError("provider down")

    async def no_sleep(_delay):
        return None

    monkeypatch.setattr("infrastructure.llm_client.asyncio.sleep", no_sleep)

    with pytest.raises(LLMProviderError, match="failed after retries"):
        await service.generate_text(system="system", user="user")

    assert raw_client.chat.completions.create.call_count == TRANSPORT_RETRIES


@pytest.mark.unit
@pytest.mark.no_network
async def test_generate_text_rejects_empty_provider_response(llm_service):
    service, raw_client, _, _, _ = llm_service
    raw_client.chat.completions.create.return_value = SimpleNamespace(choices=[])

    with pytest.raises(LLMResponseError, match="no completion choices"):
        await service.generate_text(system="system", user="user")


@pytest.mark.unit
@pytest.mark.no_network
async def test_stream_with_tools_preserves_ids_and_exact_usage(llm_service):
    service, raw_client, _, _, _ = llm_service
    tool_call = SimpleNamespace(
        index=0,
        id="call-1",
        function=SimpleNamespace(name="search_messages", arguments='{"query":"x"}'),
    )
    usage = SimpleNamespace(
        prompt_tokens=10,
        completion_tokens=4,
        total_tokens=14,
    )
    raw_client.chat.completions.create.return_value = async_chunks(
        stream_chunk(content="Need evidence. "),
        stream_chunk(tool_calls=[tool_call]),
        stream_chunk(usage=usage),
    )

    events = [
        event
        async for event in service.stream_with_tools(
            system="system",
            user="user",
            tools=[],
        )
    ]

    assert all(set(event) == {"event", "data"} for event in events)
    assert events[-2]["data"]["calls"] == [
        {
            "id": "call-1",
            "name": "search_messages",
            "arguments": '{"query":"x"}',
        }
    ]
    assert events[-1] == {
        "event": "step_completed",
        "data": {
            "content": "Need evidence. ",
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 4,
                "total_tokens": 14,
                "cached_prompt_tokens": 0,
                "cache_write_tokens": 0,
                "cost_usd": None,
                "approximate": False,
            },
            "finish_reason": None,
        },
    }


@pytest.mark.unit
@pytest.mark.no_network
async def test_stream_with_tools_marks_estimated_usage(llm_service):
    service, raw_client, _, _, _ = llm_service
    service._tokenizer = None
    raw_client.chat.completions.create.return_value = async_chunks(
        stream_chunk(content="plain text")
    )

    events = [
        event
        async for event in service.stream_with_tools(
            system="system",
            user="user",
            tools=[],
        )
    ]

    assert events[-1]["event"] == "step_completed"
    assert events[-1]["data"]["usage"]["approximate"] is True


@pytest.mark.unit
@pytest.mark.no_network
async def test_stream_with_tools_rejects_incomplete_calls(
    llm_service,
):
    service, raw_client, _, _, _ = llm_service
    incomplete_call = SimpleNamespace(
        index=0,
        id=None,
        function=SimpleNamespace(name=None, arguments="{}"),
    )
    raw_client.chat.completions.create.return_value = async_chunks(
        stream_chunk(tool_calls=[incomplete_call])
    )

    events = [
        event
        async for event in service.stream_with_tools(
            system="system",
            user="user",
            tools=[],
        )
    ]

    assert events == [
        {
            "event": "step_error",
            "data": {
                "kind": "provider",
                "message": "LLM returned incomplete tool calls at indexes [0]",
            },
        }
    ]


@pytest.mark.unit
@pytest.mark.no_network
async def test_stream_retries_only_before_output(llm_service, monkeypatch):
    service, raw_client, _, _, _ = llm_service
    raw_client.chat.completions.create.side_effect = [
        RuntimeError("connect failed"),
        async_chunks(stream_chunk(content="recovered")),
    ]

    async def no_sleep(_delay):
        return None

    monkeypatch.setattr("infrastructure.llm_client.asyncio.sleep", no_sleep)
    events = [
        event
        async for event in service.stream_with_tools(
            system="system",
            user="user",
            tools=[],
        )
    ]

    assert raw_client.chat.completions.create.call_count == 2
    assert events[-1]["event"] == "step_completed"


@pytest.mark.unit
@pytest.mark.no_network
async def test_stopping_a_stream_closes_the_provider_response(llm_service):
    service, raw_client, _, _, _ = llm_service

    class ProviderStream:
        closed = False

        def __aiter__(self):
            return self._chunks()

        async def _chunks(self):
            yield stream_chunk(content="partial")
            await asyncio.Event().wait()

        async def close(self):
            self.closed = True

    stream = ProviderStream()
    raw_client.chat.completions.create.return_value = stream
    events = service.stream_with_tools(system="system", user="user", tools=[])

    assert (await anext(events))["event"] == "token"
    # What a stopped run does to this generator.
    await events.aclose()

    assert stream.closed


@pytest.mark.unit
@pytest.mark.no_network
async def test_stream_does_not_retry_after_output(llm_service):
    service, raw_client, _, _, _ = llm_service

    async def interrupted_stream():
        yield stream_chunk(content="partial")
        raise RuntimeError("connection dropped")

    raw_client.chat.completions.create.return_value = interrupted_stream()
    events = [
        event
        async for event in service.stream_with_tools(
            system="system",
            user="user",
            tools=[],
        )
    ]

    assert raw_client.chat.completions.create.call_count == 1
    assert events[-1] == {
        "event": "step_error",
        "data": {
            "kind": "provider",
            "message": "Stream interrupted mid-generation: connection dropped",
        },
    }


@pytest.mark.unit
@pytest.mark.no_network
def test_update_settings_swaps_client_and_supports_clearing_credentials(
    llm_service, monkeypatch
):
    service, raw_client, _, openai, from_openai = llm_service
    replacement_raw = MagicMock()
    replacement_raw.close = AsyncMock()
    replacement_instructor = MagicMock()
    openai.return_value = replacement_raw
    from_openai.return_value = replacement_instructor

    monkeypatch.setenv("OPENROUTER_API_KEY", "new-key")
    service.update_settings(
        LLMSettings(
            base_url="https://new.test.com",
            agent_model="new-agent",
            extraction_model="new-extract",
            merge_model="new-merge",
        )
    )

    assert service._raw_client is replacement_raw
    assert service._client is replacement_instructor
    assert raw_client in service._retired_clients
    assert service.agent_model == "new-agent"
    assert service.extraction_model == "new-extract"
    assert service.merge_model == "new-merge"
    assert openai.call_count == 2
    assert from_openai.call_count == 2

    monkeypatch.delenv("OPENROUTER_API_KEY")
    service.update_settings(
        LLMSettings(
            base_url=None,
            agent_model="new-agent",
            extraction_model="new-extract",
            merge_model="new-merge",
        )
    )

    assert service.is_configured is False
    assert replacement_raw in service._retired_clients
    with pytest.raises(ConfigurationError):
        service._get_clients()


@pytest.mark.unit
@pytest.mark.no_network
def test_update_settings_initializes_client_when_key_is_added(monkeypatch):
    with (
        patch("infrastructure.llm_client.instructor.from_openai") as from_openai,
        patch("infrastructure.llm_client.AsyncOpenAI") as openai,
    ):
        raw_client = MagicMock()
        openai.return_value = raw_client
        service = LLMService(api_key="")

        monkeypatch.setenv("OPENROUTER_API_KEY", "added-later")
        service.update_settings(LLMSettings())

    assert service.is_configured is True
    openai.assert_called_once()
    from_openai.assert_called_once_with(raw_client, mode=instructor.Mode.JSON)


@pytest.mark.unit
@pytest.mark.no_network
def test_other_servers_get_their_own_key_never_the_openrouter_key(monkeypatch):
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-openrouter")
    monkeypatch.delenv("LLM_SERVER_API_KEY", raising=False)
    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI") as openai,
    ):
        service = LLMService(api_key="")
        service.update_settings(LLMSettings(base_url="http://10.0.0.5:8000/v1"))
        assert openai.call_args.kwargs["api_key"] == "no-key-required"

        monkeypatch.setenv("LLM_SERVER_API_KEY", "vm-key")
        service.update_settings(LLMSettings(base_url="http://10.0.0.5:8000/v1"))
        assert openai.call_args.kwargs["api_key"] == "vm-key"

        service.update_settings(LLMSettings())  # back to OpenRouter
        assert openai.call_args.kwargs["api_key"] == "sk-openrouter"


@pytest.mark.unit
@pytest.mark.no_network
def test_environment_base_url_overrides_settings(monkeypatch):
    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI") as openai,
    ):
        monkeypatch.setenv("KNOGGIN_LLM_BASE_URL", "http://ollama:11434/v1")
        service = LLMService(api_key="", base_url="http://localhost:11434/v1")
        assert service._base_url == "http://ollama:11434/v1"
        assert openai.call_args.kwargs["base_url"] == "http://ollama:11434/v1"

        service.update_settings(LLMSettings(base_url="http://localhost:11434/v1"))
        assert service._base_url == "http://ollama:11434/v1"

        monkeypatch.setenv("KNOGGIN_LLM_BASE_URL", "  ")  # blank means no override
        service.update_settings(LLMSettings(base_url="http://localhost:11434/v1"))
        assert service._base_url == "http://localhost:11434/v1"


@pytest.mark.unit
@pytest.mark.no_network
async def test_close_closes_only_owned_raw_client(llm_service):
    service, raw_client, _, _, _ = llm_service

    await service.close()
    await service.close()

    raw_client.close.assert_awaited_once()
    assert service.is_configured is False


@pytest.mark.unit
@pytest.mark.no_network
async def test_hot_reload_does_not_close_client_used_by_inflight_request(
    llm_service, monkeypatch
):
    service, raw_client, _, openai, from_openai = llm_service
    request_started = asyncio.Event()
    release_request = asyncio.Event()

    async def delayed_completion(**_kwargs):
        request_started.set()
        await release_request.wait()
        return SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content="old client"))]
        )

    raw_client.chat.completions.create.side_effect = delayed_completion
    request = asyncio.create_task(service.generate_text(system="system", user="user"))
    await request_started.wait()

    replacement_raw = MagicMock()
    replacement_raw.close = AsyncMock()
    openai.return_value = replacement_raw
    from_openai.return_value = MagicMock()
    monkeypatch.setenv("OPENROUTER_API_KEY", "replacement-key")
    service.update_settings(LLMSettings())

    raw_client.close.assert_not_awaited()
    release_request.set()
    assert await request == "old client"
    await asyncio.sleep(0)
    raw_client.close.assert_awaited_once()


@pytest.mark.unit
@pytest.mark.no_network
async def test_closed_service_rejects_requests_and_updates(llm_service):
    service, _, _, _, _ = llm_service
    await service.close()

    with pytest.raises(ConfigurationError, match="closed"):
        await service.generate_text(system="system", user="user")
    with pytest.raises(RuntimeError, match="closed"):
        service.update_settings(LLMSettings())


@pytest.mark.unit
@pytest.mark.no_network
def test_trace_output_is_bounded(llm_service):
    service, _, _, _, _ = llm_service
    service._trace_exchange("model", "u" * 25_000, "r" * 25_000)

    message = service._trace.debug.call_args.args[0]
    assert "characters omitted" in message
    assert len(message) < 41_000


@pytest.mark.unit
@pytest.mark.no_network
async def test_generate_structured_runs_through_real_instructor(monkeypatch):
    """Mocked Instructor clients cannot catch kwargs the real library rejects."""
    import json

    from openai import AsyncOpenAI as RealAsyncOpenAI

    requests = []

    def respond(request):
        requests.append(json.loads(request.content))
        return httpx.Response(200, json={
            "id": "chatcmpl-1", "object": "chat.completion", "created": 0,
            "model": "local-model",
            "choices": [{"index": 0, "finish_reason": "stop", "message": {
                "role": "assistant", "content": '{"name": "Alice"}'}}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8},
        })

    def openai_over_fake_transport(**kwargs):
        return RealAsyncOpenAI(
            **kwargs, http_client=httpx.AsyncClient(transport=httpx.MockTransport(respond))
        )

    monkeypatch.setattr("infrastructure.llm_client.AsyncOpenAI", openai_over_fake_transport)
    service = LLMService(
        api_key="local", base_url="http://localhost:11434/v1",
        agent_model="local-model", extraction_model="local-model", merge_model="local-model",
    )

    result = await service.generate_structured(
        response_model=DummyModel, system="Extract.", user="Alice is here.",
    )

    assert result.name == "Alice"
    assert requests[0]["model"] == "local-model"
    await service.close()


@pytest.mark.unit
@pytest.mark.no_network
def test_local_provider_needs_no_api_key_but_openrouter_does():
    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI") as openai,
    ):
        local = LLMService(api_key="", base_url="http://localhost:11434/v1")
        hosted = LLMService(api_key="")

    assert local.is_configured
    assert openai.call_args.kwargs["api_key"] == "no-key-required"
    assert not hosted.is_configured


@pytest.mark.unit
@pytest.mark.no_network
async def test_wrapped_provider_timeout_is_a_transient_transport_failure(
    llm_service, monkeypatch
):
    from instructor.core.exceptions import FailedAttempt, InstructorRetryException

    service, _, instructor_client, _, _ = llm_service
    monkeypatch.setattr("infrastructure.llm_client.asyncio.sleep", AsyncMock())
    timeout = APITimeoutError(request=httpx.Request("POST", "https://llm.test"))
    wrapped = InstructorRetryException(
        "Request timed out.", n_attempts=1, total_usage=0,
        failed_attempts=[FailedAttempt(1, timeout, None)],
    )
    instructor_client.chat.completions.create_with_completion.side_effect = wrapped

    with pytest.raises(LLMProviderError) as caught:
        await service.generate_structured(
            response_model=DummyModel, system="system", user="user",
        )

    assert caught.value.transient is True
    # Retried as transport, not as invalid output.
    assert (
        instructor_client.chat.completions.create_with_completion.await_count
        == TRANSPORT_RETRIES
    )


@pytest.mark.unit
@pytest.mark.no_network
async def test_cached_prompt_tokens_are_reported_per_model(llm_service):
    service, raw_client, _, _, _ = llm_service
    raw_client.chat.completions.create.return_value = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="ok"))],
        usage=SimpleNamespace(
            prompt_tokens=1000, completion_tokens=10,
            prompt_tokens_details=SimpleNamespace(cached_tokens=900),
        ),
    )

    await service.generate_text(system="system", user="user", model="m1")
    await service.generate_text(system="system", user="user", model="m1")

    # Gemini-style usage: a write is also counted inside cached_tokens.
    raw_client.chat.completions.create.return_value = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="ok"))],
        usage=SimpleNamespace(
            prompt_tokens=1000, completion_tokens=10,
            prompt_tokens_details=SimpleNamespace(cached_tokens=1000, cache_write_tokens=1000),
        ),
    )
    await service.generate_text(system="system", user="user", model="m1")

    cache = (await service.spending_snapshot())["prompt_cache"]
    assert cache["m1"] == {
        "requests": 3, "prompt_tokens": 3000, "cached_prompt_tokens": 1800,
        "cache_write_tokens": 1000, "hit_rate": 0.6,
    }


@pytest.mark.unit
@pytest.mark.no_network
async def test_silently_truncated_prompt_fails_loudly(llm_service):
    from common.exceptions import LLMContextTruncatedError

    service, raw_client, instructor_client, _, _ = llm_service
    long_prompt = "word " * 5_000
    # A local server with a small context reports far fewer prompt tokens.
    instructor_client.chat.completions.create_with_completion.return_value = (
        DummyModel(name="partial"),
        SimpleNamespace(usage=SimpleNamespace(prompt_tokens=2_048, completion_tokens=5)),
    )
    with pytest.raises(LLMContextTruncatedError, match="OLLAMA_CONTEXT_LENGTH"):
        await service.generate_structured(
            response_model=DummyModel, system=long_prompt, user="user",
        )

    raw_client.chat.completions.create.return_value = async_chunks(
        stream_chunk(content="partial"),
        stream_chunk(usage=SimpleNamespace(prompt_tokens=2_048, completion_tokens=1, total_tokens=2_049)),
    )
    events = [
        event async for event in service.stream_with_tools(
            system=long_prompt, user="user", tools=[],
        )
    ]
    assert events[-1]["event"] == "step_error"
    assert events[-1]["data"]["code"] == "provider_context_limit"
    assert raw_client.chat.completions.create.call_args.kwargs["stream_options"] == {
        "include_usage": True
    }

    # A usage of zero prompt tokens is an uncounted call, not a cut prompt.
    raw_client.chat.completions.create.return_value = async_chunks(
        stream_chunk(content="whole"),
        stream_chunk(usage=SimpleNamespace(prompt_tokens=0, completion_tokens=1, total_tokens=1)),
    )
    events = [
        event async for event in service.stream_with_tools(
            system=long_prompt, user="user", tools=[],
        )
    ]
    assert events[-1]["event"] != "step_error"


@pytest.mark.unit
@pytest.mark.no_network
def test_local_thinking_switch_maps_to_reasoning_effort():
    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI"),
    ):
        local = LLMService(base_url="http://localhost:11434/v1", thinking="planning_only")
        hosted = LLMService(api_key="key", thinking="off")
        full = LLMService(base_url="http://localhost:11434/v1", thinking="provider_default")

    assert local._provider_extra_body("high") is None
    assert local._provider_extra_body("medium") == {"reasoning_effort": "none"}
    assert local._provider_extra_body(None) == {"reasoning_effort": "none"}
    # OpenRouter keeps its own reasoning budgets.
    assert "reasoning_effort" not in hosted._provider_extra_body("medium")
    assert full._provider_extra_body("medium") is None


@pytest.mark.unit
@pytest.mark.no_network
def test_openrouter_thinking_budget_fits_under_the_reply_cap():
    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI"),
    ):
        service = LLMService(api_key="key")
    # A budget over max_completion_tokens is rejected by providers.
    assert service._openrouter_extra_body("high", 2_000)["reasoning"] == {
        "max_tokens": 1_488
    }
    assert service._openrouter_extra_body("high", None)["reasoning"] == {
        "max_tokens": 4_096
    }
    # Below the 1024 minimum, skip thinking rather than send a bad request.
    assert "reasoning" not in service._openrouter_extra_body("medium", 1_200)


@pytest.mark.unit
@pytest.mark.no_network
def test_openrouter_thinking_budgets_come_from_settings():
    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI"),
    ):
        service = LLMService(
            api_key="key", planning_thinking_tokens=6_000, step_thinking_tokens=0
        )
    assert service._openrouter_extra_body("high", 8_000)["reasoning"] == {
        "max_tokens": 6_000
    }
    assert "reasoning" not in service._openrouter_extra_body("medium", 8_000)


@pytest.mark.unit
@pytest.mark.no_network
def test_request_omits_parameters_the_listed_model_does_not_take():
    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI"),
    ):
        service = LLMService(api_key="key")
    service._listed_parameters = {
        "anthropic/claude-haiku-5.5": frozenset({"tools", "reasoning", "max_tokens"}),
        "plain/model": frozenset({"temperature", "tools"}),
    }

    haiku = service._request_options(
        "anthropic/claude-haiku-5.5", temperature=0.2, reasoning="high",
        max_completion_tokens=2_000,
    )
    plain = service._request_options("plain/model", temperature=0.2, reasoning="high")
    unknown = service._request_options("unlisted/model", temperature=0.2, reasoning=None)

    assert "temperature" not in haiku
    assert haiku["extra_body"]["reasoning"] == {"max_tokens": 1_488}
    assert plain["temperature"] == 0.2 and "reasoning" not in plain["extra_body"]
    assert unknown["temperature"] == 0.2


def _listed_row(model_id: str, reasoning: dict | None) -> SimpleNamespace:
    return SimpleNamespace(
        id=model_id, context_length=1_000_000,
        supported_parameters=["tools", "reasoning", "max_tokens"],
        reasoning=reasoning, pricing={"prompt": "0.0000001", "completion": "0.0000005"},
    )


def _hosted_service(thinking: str = "planning_only") -> LLMService:
    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI"),
    ):
        service = LLMService(api_key="key", thinking=thinking)
    service._store_model_list(SimpleNamespace(data=[
        _listed_row("anthropic/claude-haiku-5.5", {
            "mandatory": False, "default_effort": "medium",
            "supported_efforts": ["max", "xhigh", "high", "medium", "low", "none"],
        }),
        _listed_row("google/gemini-3.1-pro-preview", {
            "mandatory": True, "default_effort": "medium",
            "supported_efforts": ["high", "medium", "low"],
        }),
        _listed_row("any/effort", {"mandatory": False, "supported_efforts": None}),
        _listed_row("google/gemma-4-26b-a4b-it", {"mandatory": False, "default_enabled": False}),
        _listed_row("off/by-default", {
            "mandatory": False, "default_enabled": False, "supported_efforts": ["high", "low"],
        }),
        _listed_row("plain/model", None),
    ]))
    return service


def _sent_reasoning(service: LLMService, model: str, reasoning: str | None, **kwargs):
    options = service._request_options(model, temperature=0.2, reasoning=reasoning, **kwargs)
    return options["extra_body"].get("reasoning")


@pytest.mark.unit
@pytest.mark.no_network
def test_openrouter_asks_a_listed_reasoning_model_not_to_think():
    service = _hosted_service()

    # Memory building and other small calls send no level; without an effort
    # most reasoning models think at their default.
    assert _sent_reasoning(service, "anthropic/claude-haiku-5.5", None) == {"effort": "none"}
    assert _sent_reasoning(service, "anthropic/claude-haiku-5.5", "low") == {"effort": "none"}
    assert _sent_reasoning(service, "any/effort", None) == {"effort": "none"}
    # Mandatory thinking rejects "none", so the lowest listed effort is sent.
    assert _sent_reasoning(service, "google/gemini-3.1-pro-preview", None) == {"effort": "low"}
    # A model with no effort choice, or that does not think by default, is left alone.
    assert _sent_reasoning(service, "google/gemma-4-26b-a4b-it", None) is None
    assert _sent_reasoning(service, "off/by-default", None) is None
    assert _sent_reasoning(service, "plain/model", None) is None
    assert _sent_reasoning(service, "unlisted/model", None) is None


@pytest.mark.unit
@pytest.mark.no_network
def test_openrouter_agent_steps_keep_their_budgets_and_off_means_off():
    service = _hosted_service()
    assert _sent_reasoning(
        service, "anthropic/claude-haiku-5.5", "high", max_completion_tokens=8_000
    ) == {"max_tokens": 4_096}
    # A step budget too small to think turns thinking off instead of leaving
    # the model at its default.
    assert _sent_reasoning(
        service, "anthropic/claude-haiku-5.5", "medium", max_completion_tokens=1_200
    ) == {"effort": "none"}

    off = _hosted_service("off")
    assert _sent_reasoning(
        off, "anthropic/claude-haiku-5.5", "high", max_completion_tokens=8_000
    ) == {"effort": "none"}

    full = _hosted_service("provider_default")
    assert _sent_reasoning(full, "anthropic/claude-haiku-5.5", None) is None
    assert _sent_reasoning(
        full, "anthropic/claude-haiku-5.5", "high", max_completion_tokens=8_000
    ) == {"max_tokens": 4_096}


@pytest.mark.unit
@pytest.mark.no_network
async def test_openrouter_request_carries_the_no_thinking_effort(monkeypatch):
    import json as jsonlib

    bodies = []

    def respond(request):
        if request.url.path == "/api/v1/models":
            return httpx.Response(200, json={"object": "list", "data": [
                {"id": "anthropic/claude-haiku-5.5", "object": "model", "created": 0,
                 "owned_by": "anthropic", "context_length": 1_000_000,
                 "supported_parameters": ["reasoning", "max_tokens"],
                 "reasoning": {"mandatory": False,
                               "supported_efforts": ["high", "medium", "low", "none"]},
                 "pricing": {"prompt": "0.0000001", "completion": "0.0000005"}},
            ]})
        bodies.append(jsonlib.loads(request.content))
        return httpx.Response(200, json={
            "id": "c", "object": "chat.completion", "created": 0, "model": "m",
            "choices": [{"index": 0, "finish_reason": "stop",
                         "message": {"role": "assistant", "content": "ok"}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12},
        })

    service = _service_over(monkeypatch, "https://openrouter.ai/api/v1", respond)
    assert await service.generate_text(
        system="s", user="u", model="anthropic/claude-haiku-5.5"
    ) == "ok"
    assert bodies[-1]["reasoning"] == {"effort": "none"}
    assert "temperature" not in bodies[-1]


@pytest.mark.unit
@pytest.mark.no_network
def test_local_models_are_fast_by_default_and_full_thinking_is_warned():
    from common.schema.settings import LLMSettings
    from infrastructure.llm_client import local_thinking_warning

    assert LLMSettings().thinking == "planning_only"
    local = "http://localhost:11434/v1"
    assert local_thinking_warning(local, "planning_only") is None
    assert "slower" in local_thinking_warning(local, "provider_default")
    # OpenRouter is unaffected by local thinking control.
    assert local_thinking_warning(None, "provider_default") is None


def _service_over(monkeypatch, base_url, respond):
    """An LLMService whose OpenAI client and Ollama probe share one fake server."""
    from openai import AsyncOpenAI as RealAsyncOpenAI

    transport = httpx.MockTransport(respond)

    class FakeServerClient(httpx.AsyncClient):
        def __init__(self, **kwargs):
            super().__init__(transport=transport, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", FakeServerClient)
    monkeypatch.setattr(
        "infrastructure.llm_client.AsyncOpenAI",
        lambda **kwargs: RealAsyncOpenAI(**kwargs, http_client=FakeServerClient()),
    )
    return LLMService(api_key="key", base_url=base_url)


@pytest.mark.unit
@pytest.mark.no_network
async def test_ollama_context_window_is_the_loaded_size_not_the_model_maximum(monkeypatch):
    loaded = []
    paths = []

    def respond(request):
        paths.append(request.url.path)
        if request.url.path == "/api/ps":
            return httpx.Response(200, json={"models": loaded})
        return httpx.Response(200, json={"object": "list", "data": [
            {"id": "qwen3:latest", "object": "model", "created": 0, "owned_by": "library"},
        ]})

    service = _service_over(monkeypatch, "http://localhost:11434/v1", respond)

    # Not loaded yet: Ollama's model list has no size, so the size is unknown.
    assert await service.context_window("qwen3") is None
    loaded.append({"name": "qwen3:latest", "model": "qwen3:latest", "context_length": 8192})
    assert await service.context_window("qwen3") == 8192
    assert paths.count("/v1/models") == 1
    await service.close()


@pytest.mark.unit
@pytest.mark.no_network
async def test_listed_context_window_is_fetched_once_and_ollama_probe_stops(monkeypatch):
    paths = []

    def respond(request):
        paths.append(request.url.path)
        if request.url.path == "/v1/models":
            return httpx.Response(200, json={"object": "list", "data": [
                {"id": "big", "object": "model", "created": 0, "owned_by": "x",
                 "max_model_len": 262_144},
            ]})
        return httpx.Response(404)

    service = _service_over(monkeypatch, "http://vllm.local/v1", respond)

    assert await service.context_window("big") == 262_144
    assert await service.context_window("big") == 262_144
    assert await service.context_window("unknown") is None
    assert paths == ["/api/ps", "/v1/models"]
    await service.close()


@pytest.mark.unit
@pytest.mark.no_network
async def test_openrouter_listed_prices_price_calls_without_user_pricing(monkeypatch):
    paths = []

    def respond(request):
        paths.append(request.url.path)
        if request.url.path == "/api/v1/models":
            return httpx.Response(200, json={"object": "list", "data": [
                {"id": "google/gemini-2.5-flash", "object": "model", "created": 0,
                 "owned_by": "google", "context_length": 1_048_576,
                 "pricing": {"prompt": "0.000002", "completion": "0.00001"}},
                {"id": "openrouter/auto", "object": "model", "created": 0,
                 "owned_by": "openrouter", "pricing": {"prompt": "-1", "completion": "-1"}},
            ]})
        return httpx.Response(200, json={
            "id": "c", "object": "chat.completion", "created": 0, "model": "m",
            "choices": [{"index": 0, "finish_reason": "stop",
                         "message": {"role": "assistant", "content": "ok"}}],
            "usage": {"prompt_tokens": 1_000, "completion_tokens": 100, "total_tokens": 1_100},
        })

    service = _service_over(monkeypatch, "https://openrouter.ai/api/v1", respond)
    await service.spending_ledger.update_settings(LLMSpendingBudgetSettings(limit_usd=1.0))

    assert await service.generate_text(system="s", user="u", model="google/gemini-2.5-flash") == "ok"
    assert await service.generate_text(system="s", user="u", model="google/gemini-2.5-flash") == "ok"
    snapshot = await service.spending_snapshot()
    # 1,000 prompt tokens at $2/M plus 100 completion tokens at $10/M, twice.
    assert snapshot["spent_usd"] == pytest.approx(2 * 0.003)
    assert paths.count("/api/v1/models") == 1
    assert await service.context_window("google/gemini-2.5-flash") == 1_048_576

    # A model OpenRouter prices per request (-1) is not given a made-up price.
    with pytest.raises(ConfigurationError, match="no price for model 'openrouter/auto'"):
        await service.generate_text(system="s", user="u", model="openrouter/auto")
    await service.close()


def _service_over_fake_http(monkeypatch, body):
    from openai import AsyncOpenAI as RealAsyncOpenAI

    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(200, json={
            "id": "chatcmpl-1", "object": "chat.completion", "created": 0,
            "model": "local-model",
            "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8},
            **body,
        })

    monkeypatch.setattr(
        "infrastructure.llm_client.AsyncOpenAI",
        lambda **kwargs: RealAsyncOpenAI(
            **kwargs, http_client=httpx.AsyncClient(transport=httpx.MockTransport(respond))
        ),
    )
    service = LLMService(
        api_key="local", base_url="http://localhost:11434/v1",
        agent_model="local-model", extraction_model="local-model", merge_model="local-model",
    )
    return service, requests


def _reply(content):
    return {"choices": [{"index": 0, "finish_reason": "stop", "message": {
        "role": "assistant", "content": content}}]}


@pytest.mark.unit
@pytest.mark.no_network
async def test_provider_content_block_is_a_refusal(monkeypatch):
    # OpenRouter's shape for a Gemini PROHIBITED_CONTENT block.
    service, requests = _service_over_fake_http(monkeypatch, {"choices": [], "error": {
        "message": "Gemini blocked the request: PROHIBITED_CONTENT", "code": 403,
        "metadata": {"error_type": "content_policy_violation"},
    }})

    with pytest.raises(LLMRefusalError) as raised:
        await service.generate_structured(
            response_model=DummyModel, system="Extract.", user="text"
        )
    assert raised.value.details["refusal_reason"] == "provider_content_policy"
    assert raised.value.details["finish_reason"] == "none"
    assert len(requests) == 1
    await service.close()


@pytest.mark.unit
@pytest.mark.no_network
async def test_model_apology_instead_of_json_is_a_refusal(monkeypatch):
    service, _ = _service_over_fake_http(
        monkeypatch, _reply("I'm sorry, but I cannot assist with that request.")
    )

    with pytest.raises(LLMRefusalError) as raised:
        await service.generate_structured(
            response_model=DummyModel, system="Extract.", user="text"
        )
    assert raised.value.details["refusal_reason"] == "refusal_text"
    assert raised.value.details["finish_reason"] == "stop"
    await service.close()


@pytest.mark.unit
@pytest.mark.no_network
async def test_malformed_output_is_not_a_refusal(monkeypatch):
    service, _ = _service_over_fake_http(monkeypatch, _reply('{"title": "wrong field"}'))

    with pytest.raises(LLMResponseError) as raised:
        await service.generate_structured(
            response_model=DummyModel, system="Extract.", user="text"
        )
    assert not isinstance(raised.value, LLMRefusalError)
    await service.close()


def test_counting_tokens_accepts_text_that_spells_a_special_token():
    # A message quoting a model's control token once blocked a project's memory.
    client = object.__new__(LLMService)
    client._tokenizer = tiktoken.get_encoding("cl100k_base")
    text = "the model printed <|endoftext|> and stopped"

    assert client.count_tokens(text) > 0
    assert client.count_tokens_batch([text]) == [client.count_tokens(text)]


@pytest.mark.no_network
async def test_a_hot_budget_update_is_kept_until_done_and_its_failure_logged(llm_service):
    from loguru import logger

    service = llm_service[0]

    async def failing_update(_settings):
        raise RuntimeError("ledger offline")

    service._spending_ledger.update_settings = failing_update
    messages = []
    sink = logger.add(lambda message: messages.append(str(message)), level="ERROR")
    try:
        service._schedule_budget_settings_update(object())
        assert len(service._budget_update_tasks) == 1  # held, not left to the GC
        await asyncio.gather(*service._budget_update_tasks, return_exceptions=True)
        await asyncio.sleep(0)
    finally:
        logger.remove(sink)

    assert service._budget_update_tasks == set()
    assert any("Could not apply the new LLM spending budget" in m for m in messages)


@pytest.mark.no_network
async def test_a_failed_model_list_is_not_fetched_again_on_every_call(llm_service):
    service, raw_client, *_ = llm_service
    service._raw_client = raw_client
    service._listed_windows = None
    raw_client.models.list = AsyncMock(side_effect=ConnectionError("provider down"))

    # Concurrent callers share one fetch, and later calls back off.
    await asyncio.gather(*(service._load_model_list() for _ in range(5)))
    await service._load_model_list()
    assert raw_client.models.list.await_count == 1

    service._model_list_retry_at = 0.0  # the back-off has passed
    raw_client.models.list = AsyncMock(return_value=MagicMock(data=[]))
    await service._load_model_list()
    assert raw_client.models.list.await_count == 1
    assert service._listed_windows == {}


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("error", "charged"),
    [
        # Sent, and possibly processed: the spending cap counts the estimate.
        (lambda request: APITimeoutError(request=request), True),
        # Never reached the provider: nothing is billed.
        (lambda request: APIConnectionError(request=request), False),
    ],
)
async def test_a_failed_call_is_charged_only_when_the_provider_may_bill_it(
    llm_service, monkeypatch, error, charged,
):
    service, raw_client, _, _, _ = llm_service
    await service.spending_ledger.update_settings(LLMSpendingBudgetSettings(
        fallback_pricing=LLMModelPricing(
            input_usd_per_million_tokens=1.0, output_usd_per_million_tokens=1.0,
        ),
    ))
    raw_client.chat.completions.create.side_effect = error(
        httpx.Request("POST", "https://example.test/v1/chat/completions")
    )

    async def no_sleep(_delay):
        return None

    monkeypatch.setattr("infrastructure.llm_client.asyncio.sleep", no_sleep)
    with pytest.raises(LLMProviderError):
        await service.generate_text(system="system", user="user")

    snapshot = await service.spending_snapshot()
    assert (snapshot["spent_usd"] > 0) is charged


@pytest.mark.unit
@pytest.mark.no_network
async def test_generate_structured_records_the_cost_the_provider_billed(llm_service):
    """Instructor swaps each response's usage for its own total, which has no
    cost; the cost the provider billed reaches the ledger anyway."""
    service, _, instructor_client, _, _ = llm_service

    async def create_with_completion(**kwargs):
        billed = SimpleNamespace(
            prompt_tokens=100, completion_tokens=20, cost=0.0042, prompt_tokens_details=None
        )
        kwargs["hooks"].emit_completion_response(SimpleNamespace(usage=billed))
        total = SimpleNamespace(prompt_tokens=100, completion_tokens=20, prompt_tokens_details=None)
        return DummyModel(name="test"), SimpleNamespace(usage=total, choices=[])

    instructor_client.chat.completions.create_with_completion.side_effect = create_with_completion
    record = service._spending_ledger.record
    service._spending_ledger.record = AsyncMock(side_effect=record)

    await service.generate_structured(
        system="System prompt", user="User prompt", response_model=DummyModel
    )

    kwargs = service._spending_ledger.record.call_args.kwargs
    assert kwargs["reported_cost_usd"] == pytest.approx(0.0042)
    assert kwargs["approximate_usage"] is False


@pytest.mark.unit
@pytest.mark.no_network
def test_openrouter_sends_no_effort_a_model_cannot_take():
    service = _hosted_service()
    no_reasoning = _listed_row("no/reasoning", None)
    no_reasoning.supported_parameters = ["tools", "max_tokens"]
    service._store_model_list(SimpleNamespace(data=[
        _listed_row("mandatory/any-effort", {"mandatory": True, "supported_efforts": None}),
        _listed_row("empty/efforts", {"mandatory": False, "supported_efforts": []}),
        no_reasoning,
    ]))

    # Mandatory thinking with no listed effort has no lowest one to pick.
    assert _sent_reasoning(service, "mandatory/any-effort", None) is None
    assert _sent_reasoning(service, "empty/efforts", None) is None
    # A model that does not take the reasoning parameter is sent none, even
    # on a thinking step, since the request requires every parameter it sends.
    assert _sent_reasoning(
        service, "no/reasoning", "high", max_completion_tokens=8_000
    ) is None

    with pytest.raises(ValueError, match="Unsupported reasoning level"):
        _sent_reasoning(service, "anthropic/claude-haiku-5.5", "extreme")

@pytest.mark.unit
@pytest.mark.no_network
def test_utility_model_calls_never_think_even_when_the_provider_decides():
    full = _hosted_service("provider_default")
    # provider_default leaves other calls alone, but a utility-model call is off.
    assert _sent_reasoning(full, "anthropic/claude-haiku-5.5", None) is None
    assert _sent_reasoning(full, "anthropic/claude-haiku-5.5", "off") == {"effort": "none"}
    assert _sent_reasoning(full, "google/gemini-3.1-pro-preview", "off") == {"effort": "low"}
    assert _sent_reasoning(full, "plain/model", "off") is None
    assert _sent_reasoning(_hosted_service(), "anthropic/claude-haiku-5.5", "off") == {
        "effort": "none"
    }

    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI"),
    ):
        local = LLMService(base_url="http://localhost:11434/v1", thinking="provider_default")
    assert local._provider_extra_body(None) is None
    assert local._provider_extra_body("off") == {"reasoning_effort": "none"}


@pytest.mark.unit
@pytest.mark.no_network
def test_the_utility_model_is_the_extraction_model_until_one_is_chosen(monkeypatch):
    monkeypatch.setenv("OPENROUTER_API_KEY", "key")
    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI"),
    ):
        service = LLMService(api_key="key", extraction_model="extract-v1")
        assert service.utility_model == "extract-v1"

        service.update_settings(LLMSettings(extraction_model="extract-v2", utility_model="small-v1"))
        assert service.utility_model == "small-v1"
        # Clearing it hands the jobs back to the extraction model in use.
        service.update_settings(LLMSettings(extraction_model="extract-v2", utility_model="  "))
        assert service.utility_model == "extract-v2"

    chosen = LLMService(api_key="", utility_model="small-v1")
    assert chosen.utility_model == "small-v1"



GPU = "http://gpu-box:11434/v1"


def _clients(monkeypatch):
    """AsyncOpenAI and Instructor patched to hand out one client per build."""

    for name in ("LLM_SERVER_API_KEY", "SECOND_SERVER_API_KEY", "KNOGGIN_LLM_BASE_URL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr("common.credential_store._path", lambda: None)
    raws, instructors = [], []

    def raw(**kwargs):
        client = MagicMock()
        client.close = AsyncMock()
        client.built_with = kwargs
        raws.append(client)
        return client

    def instructed(client, **_kwargs):
        wrapper = MagicMock()
        wrapper.raw = client
        wrapper.chat.completions.create_with_completion = AsyncMock(
            return_value=(DummyModel(name="done"), MagicMock())
        )
        instructors.append(wrapper)
        return wrapper

    patches = (
        patch("infrastructure.llm_client.instructor.from_openai", side_effect=instructed),
        patch("infrastructure.llm_client.AsyncOpenAI", side_effect=raw),
    )
    return raws, instructors, patches


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_role_on_the_second_server_is_sent_there(monkeypatch):
    raws, instructors, (patch_instructor, patch_openai) = _clients(monkeypatch)
    # Neither base_url's key nor its environment override reaches the second
    # server.
    monkeypatch.setenv("LLM_SERVER_API_KEY", "base-server-key")
    monkeypatch.setenv("KNOGGIN_LLM_BASE_URL", "http://base.test/v1")
    with patch_instructor, patch_openai:
        service = LLMService(
            api_key="base-server-key", agent_model="agent-v1", extraction_model="qwen3:8b",
            utility_model="gemma4:e4b", second_server_url=GPU,
            second_server_models=frozenset({"qwen3:8b", "gemma4:e4b"}),
        )
        main, second = instructors
        assert main.raw.built_with["base_url"] == "http://base.test/v1"
        assert second.raw.built_with["base_url"] == GPU
        assert second.raw.built_with["api_key"] == "no-key-required"

        # Memory building's default model runs there, and so does the utility model.
        await service.generate_structured(response_model=DummyModel, system="Extract.", user="u")
        await service.generate_utility(response_model=DummyModel, system="Cite.", user="u")
        await service.generate_structured(
            response_model=DummyModel, system="s", user="u", model="agent-v1"
        )

    extraction, small = second.chat.completions.create_with_completion.call_args_list
    assert extraction.kwargs["model"] == "qwen3:8b"
    assert extraction.kwargs["messages"][0] == {"role": "system", "content": "Extract."}
    assert extraction.kwargs["extra_body"] == {"reasoning_effort": "none"}
    assert small.kwargs["model"] == "gemma4:e4b"
    assert small.kwargs["temperature"] == 0.0
    assert main.chat.completions.create_with_completion.call_args.kwargs["model"] == "agent-v1"


@pytest.mark.unit
@pytest.mark.no_network
async def test_streams_text_and_context_sizes_follow_the_model_to_its_server(monkeypatch):
    _, _, (patch_instructor, patch_openai) = _clients(monkeypatch)
    with patch_instructor, patch_openai:
        service = LLMService(
            api_key="key", agent_model="qwen3:32b", second_server_url=GPU,
            second_server_models=frozenset({"qwen3:32b"}),
        )
    second = service._second
    seen = []

    async def stream(**kwargs):
        seen.append(kwargs)
        yield {"event": "token", "data": {"content": "hi"}}

    second.stream_with_tools = stream
    second.generate_text = AsyncMock(return_value="text")
    second.context_window = AsyncMock(return_value=32_768)

    events = [event async for event in service.stream_with_tools(system="s", user="u", tools=[])]
    assert events == [{"event": "token", "data": {"content": "hi"}}]
    assert seen[0]["model"] == "qwen3:32b" and seen[0]["reasoning"] == "low"
    assert await service.generate_text(system="s", user="u", model="qwen3:32b") == "text"
    assert await service.context_window("qwen3:32b") == 32_768
    # A model no role on the second server names stays at base_url.
    assert service._route("anthropic/claude-haiku-5.5") is None


@pytest.mark.unit
@pytest.mark.no_network
async def test_settings_changes_start_move_and_stop_the_second_server(monkeypatch):
    raws, instructors, (patch_instructor, patch_openai) = _clients(monkeypatch)
    base = {"base_url": "http://base.test/v1", "extraction_model": "qwen3:8b"}
    with patch_instructor, patch_openai:
        # No key for base_url, so an unchanged update rebuilds nothing there.
        service = LLMService(api_key="", base_url="http://base.test/v1", extraction_model="qwen3:8b")
        assert service._route("qwen3:8b") is None

        on_gpu = LLMSettings(
            **base, second_server_url=GPU, extraction_server="second", utility_server="second"
        )
        service.update_settings(on_gpu)
        first = service._second
        assert service._route("qwen3:8b") is first
        service.update_settings(on_gpu)
        assert service._second is first and len(raws) == 2

        # A key set for the second server is read again and sent there.
        monkeypatch.setenv("SECOND_SERVER_API_KEY", "second-key")
        service.update_settings(on_gpu)
        assert raws[-1].built_with == {
            "base_url": GPU, "api_key": "second-key", "timeout": 300.0, "max_retries": 0,
        }

        # Moving the role back keeps the server but sends it nothing.
        service.update_settings(on_gpu.model_copy(update={
            "extraction_server": "base", "utility_server": "base",
        }))
        assert service._second is first and service._route("qwen3:8b") is None

        service.update_settings(on_gpu.model_copy(update={"second_server_url": "http://10.0.0.7/v1"}))
        moved = service._second
        assert moved is not first and moved._base_url == "http://10.0.0.7/v1"
        await asyncio.gather(*service._second_retirements)
        assert first._closed

        service.update_settings(LLMSettings(**base))
        assert service._second is None
        await asyncio.gather(*service._second_retirements)
        assert moved._closed

        await service.close()
    assert all(client.close.await_count for client in raws)


@pytest.mark.unit
@pytest.mark.no_network
def test_settings_put_each_model_on_one_server():
    assert LLMSettings(second_server_url=" ").second_server_url is None
    settings = LLMSettings(
        second_server_url=f"{GPU}/", extraction_model="qwen3:8b",
        extraction_server="second", utility_server="second",
    )
    assert settings.second_server_url == GPU
    assert settings.second_server_models() == {"qwen3:8b"}

    with pytest.raises(ValueError, match="second_server_url is not set"):
        LLMSettings(extraction_server="second")
    with pytest.raises(ValueError, match="can't be OpenRouter"):
        LLMSettings(second_server_url="https://openrouter.ai/api/v1")
    with pytest.raises(ValueError, match="http:// or https://"):
        LLMSettings(second_server_url="gpu-box:11434")
    # Calls find their server by model name, so one name can't be on both.
    with pytest.raises(ValueError, match="run on different servers"):
        LLMSettings(second_server_url=GPU, merge_server="second")
    with pytest.raises(ValueError, match="set utility_model"):
        LLMSettings(second_server_url=GPU, extraction_model="qwen3:8b", extraction_server="second")
