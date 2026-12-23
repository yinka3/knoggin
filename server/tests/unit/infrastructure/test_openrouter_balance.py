from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from common.exceptions import LLMBudgetExceededError
from infrastructure.openrouter_balance import OpenRouterBalance

pytestmark = [pytest.mark.unit, pytest.mark.no_network]


def _limits(*, credits=None, usage=None, key=None):
    return {
        "credits": None if credits is None else {"total_credits": credits, "total_usage": usage},
        "key": key,
    }


class _Fetch:
    def __init__(self, *answers):
        self.answers = list(answers)
        self.calls = 0

    async def __call__(self, base_url, api_key):
        self.calls += 1
        return self.answers[min(self.calls, len(self.answers)) - 1]


def _balance(fetch, clock=None):
    balance = OpenRouterBalance(fetch=fetch, clock=clock or (lambda: 0.0))
    balance.configure("https://openrouter.ai/api/v1", "key")
    return balance


async def test_the_lowest_of_credits_and_key_limit_applies():
    key = {"limit": 3.0, "limit_remaining": 2.0, "effective_budget": None}
    balance = _balance(_Fetch(_limits(credits=10.0, usage=4.0, key=key)))
    assert await balance.snapshot() == {"limit_source": "openrouter_key_limit", "remaining_usd": 2.0}

    balance = _balance(_Fetch(_limits(credits=10.0, usage=9.5, key=key)))
    assert await balance.snapshot() == {"limit_source": "openrouter_credits", "remaining_usd": 0.5}


async def test_the_budget_that_blocks_first_wins_over_the_key_limit():
    key = {"limit_remaining": 5.0, "effective_budget": {"remaining_usd": 1.25}}
    balance = _balance(_Fetch(_limits(key=key)))
    assert (await balance.snapshot())["remaining_usd"] == 1.25


async def test_an_unreadable_balance_limits_nothing():
    balance = _balance(_Fetch({"credits": None, "key": {"limit_remaining": None}}))
    assert await balance.snapshot() is None
    await balance.admit("a", 1_000.0)  # OpenRouter will say if it refuses


async def test_running_calls_and_spending_since_the_fetch_count_against_the_balance():
    fetch = _Fetch(_limits(credits=1.0, usage=0.0))
    balance = _balance(fetch)
    await balance.admit("a", 0.6)
    with pytest.raises(LLMBudgetExceededError, match="too few credits"):
        await balance.admit("b", 0.6)  # 0.6 already held of 1.0
    balance.settle("a", 0.7)
    assert (await balance.snapshot())["remaining_usd"] == pytest.approx(0.3)
    with pytest.raises(LLMBudgetExceededError):
        await balance.admit("c", 0.5)
    balance.settle("a", 5.0)  # settling twice charges once
    assert (await balance.snapshot())["remaining_usd"] == pytest.approx(0.3)
    assert fetch.calls == 1


async def test_the_balance_is_read_again_after_a_minute():
    now = [0.0]
    fetch = _Fetch(_limits(credits=1.0, usage=0.0), _limits(credits=1.0, usage=0.9))
    balance = _balance(fetch, clock=lambda: now[0])
    await balance.admit("a", 0.2)
    balance.settle("a", 0.2)
    now[0] = 61.0
    # The new numbers already include that spending.
    assert (await balance.snapshot())["remaining_usd"] == pytest.approx(0.1)
    assert fetch.calls == 2


async def test_no_key_means_no_balance_request():
    fetch = _Fetch(_limits(credits=0.0, usage=0.0))
    balance = OpenRouterBalance(fetch=fetch)
    await balance.admit("a", 1.0)
    assert fetch.calls == 0


@pytest.fixture
def openrouter_service():
    from infrastructure.llm_client import LLMService

    with (
        patch("infrastructure.llm_client.instructor.from_openai"),
        patch("infrastructure.llm_client.AsyncOpenAI") as openai,
    ):
        raw_client = MagicMock()
        raw_client.chat.completions.create = AsyncMock(return_value=SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content="ok"))]
        ))
        raw_client.models.list = AsyncMock(side_effect=RuntimeError("no list"))
        raw_client.close = AsyncMock()
        openai.return_value = raw_client
        service = LLMService(api_key="key", agent_model="a", extraction_model="e",
                             merge_model="m")
        yield service, raw_client


async def test_an_openrouter_call_stops_when_the_account_is_out_of_credits(openrouter_service):
    service, raw_client = openrouter_service
    service._openrouter_balance._fetch = _Fetch(_limits(credits=5.0, usage=5.0))

    with pytest.raises(LLMBudgetExceededError, match="Add credits"):
        await service.generate_text(system="system", user="user")

    assert raw_client.chat.completions.create.await_count == 0
    snapshot = await service.spending_snapshot()
    assert snapshot["reserved_usd"] == 0 and snapshot["request_count"] == 0
    assert snapshot["provider"] == {"limit_source": "openrouter_credits", "remaining_usd": 0.0}


async def test_an_openrouter_call_with_credits_left_runs_and_releases_its_hold(openrouter_service):
    service, raw_client = openrouter_service
    service._openrouter_balance._fetch = _Fetch(_limits(credits=5.0, usage=1.0))

    assert await service.generate_text(system="system", user="user") == "ok"

    assert raw_client.chat.completions.create.await_count == 1
    assert service._openrouter_balance._in_flight == {}
    assert (await service.spending_snapshot())["provider"]["remaining_usd"] == 4.0


def _refused(limit_source):
    import httpx
    from openai import APIStatusError

    request = httpx.Request("POST", "https://openrouter.ai/api/v1/chat/completions")
    return APIStatusError(
        "Insufficient credits",
        response=httpx.Response(402, request=request),
        body={"message": "Insufficient credits", "code": 402,
              "metadata": {"limit_source": limit_source}},
    )


async def test_a_402_from_openrouter_ends_the_call_without_retries(openrouter_service):
    service, raw_client = openrouter_service
    fetch = _Fetch(_limits(credits=5.0, usage=1.0))
    service._openrouter_balance._fetch = fetch
    raw_client.chat.completions.create.side_effect = _refused("openrouter_key_limit")

    with pytest.raises(LLMBudgetExceededError, match="key's spending limit") as refused:
        await service.generate_text(system="system", user="user")

    assert refused.value.details == {"limit_source": "openrouter_key_limit"}
    assert raw_client.chat.completions.create.await_count == 1
    # The next call reads the balance again instead of trusting the old one.
    await service.spending_snapshot()
    assert fetch.calls == 2


async def test_a_402_mid_stream_stops_the_run_as_a_spent_budget(openrouter_service):
    service, raw_client = openrouter_service
    service._openrouter_balance._fetch = _Fetch(_limits(credits=5.0, usage=1.0))
    raw_client.chat.completions.create.side_effect = _refused("openrouter_credits")

    events = [e async for e in service.stream_with_tools(system="s", user="u", tools=[])]

    assert events == [{"event": "step_error", "data": {
        "kind": "provider",
        "message": "OpenRouter refused the request: the account is out of credits. "
                   "Add credits on OpenRouter.",
        "code": "llm_budget_exhausted",
        "retryable": False,
    }}]
    assert raw_client.chat.completions.create.await_count == 1


async def test_a_budget_refusal_before_a_stream_carries_the_budget_code(openrouter_service):
    service, raw_client = openrouter_service
    service._openrouter_balance._fetch = _Fetch(_limits(credits=5.0, usage=5.0))

    [event] = [e async for e in service.stream_with_tools(system="s", user="u", tools=[])]

    assert event["event"] == "step_error"
    assert event["data"]["code"] == "llm_budget_exhausted"
    assert event["data"]["retryable"] is False
    assert raw_client.chat.completions.create.await_count == 0


async def test_a_model_with_no_price_under_a_cap_ends_the_stream_as_unconfigured(
    openrouter_service,
):
    from common.schema.settings import LLMSpendingBudgetSettings

    service, raw_client = openrouter_service
    await service._spending_ledger.update_settings(LLMSpendingBudgetSettings(limit_usd=5.0))

    [event] = [e async for e in service.stream_with_tools(system="s", user="u", tools=[])]

    assert event["event"] == "step_error"
    assert event["data"]["kind"] == "provider"
    assert event["data"]["code"] == "model_not_configured"
    assert event["data"]["retryable"] is False
    assert raw_client.chat.completions.create.await_count == 0
