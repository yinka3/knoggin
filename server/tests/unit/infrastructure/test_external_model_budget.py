import asyncio
from contextlib import asynccontextmanager

import pytest

from common.exceptions import LLMBudgetExceededError
from common.schema.settings import LLMModelPricing, LLMSpendingBudgetSettings
from infrastructure.external_model_budget import ExternalModelSpendingLedger


def settings(limit=None, reset_key="", price=1):
    return LLMSpendingBudgetSettings(
        limit_usd=limit,
        reset_key=reset_key,
        fallback_pricing=LLMModelPricing(
            input_usd_per_million_tokens=price, output_usd_per_million_tokens=0
        ),
    )


async def reserve(ledger):
    return await ledger.reserve(
        model="synthetic", estimated_prompt_tokens=100, estimated_output_tokens=0
    )


async def record(ledger, reservation):
    await ledger.record(
        reservation,
        model="synthetic",
        prompt_tokens=100,
        completion_tokens=0,
        approximate_usage=False,
        failed=False,
    )


async def test_memory_reservation_is_settled_once_after_cap_and_price_change():
    ledger = ExternalModelSpendingLedger(settings())
    reservation = await reserve(ledger)
    assert reservation.storage == "memory"
    await ledger.update_settings(settings(limit=1, price=5))
    await record(ledger, reservation)
    await record(ledger, reservation)
    snapshot = await ledger.snapshot()
    assert snapshot["spent_usd"] == pytest.approx(0.0001)
    assert snapshot["reserved_usd"] == 0
    assert snapshot["request_count"] == 1


async def test_disabling_cap_keeps_inflight_reservations_and_existing_spend():
    ledger = ExternalModelSpendingLedger(settings(limit=1))
    first = await reserve(ledger)
    await record(ledger, first)
    second = await reserve(ledger)
    await ledger.update_settings(settings())
    await record(ledger, second)
    await ledger.update_settings(settings(limit=0.0002))
    with pytest.raises(LLMBudgetExceededError):
        await reserve(ledger)
    assert (await ledger.snapshot())["spent_usd"] == pytest.approx(0.0002)


async def test_old_memory_reservation_does_not_charge_new_reset_period():
    ledger = ExternalModelSpendingLedger(settings(reset_key="old"))
    old = await reserve(ledger)
    await ledger.update_settings(settings(reset_key="new"))
    await record(ledger, old)
    snapshot = await ledger.snapshot()
    assert snapshot["spent_usd"] == 0
    assert snapshot["reserved_usd"] == 0
    assert snapshot["request_count"] == 0


async def test_billed_cost_wins_and_unpriced_models_still_record_it():
    # No prices configured at all: the provider's billed cost is the record.
    ledger = ExternalModelSpendingLedger(LLMSpendingBudgetSettings())
    reservation = await ledger.reserve(model="google/gemini-2.5-flash", estimated_prompt_tokens=100)
    await ledger.record(
        reservation, model="google/gemini-2.5-flash", prompt_tokens=100,
        completion_tokens=10, approximate_usage=False, failed=False,
        reported_cost_usd=0.0042,
    )
    # A configured price is only the fallback when the provider is silent.
    priced = ExternalModelSpendingLedger(settings(price=5))
    billed = await reserve(priced)
    await priced.record(
        billed, model="synthetic", prompt_tokens=100, completion_tokens=0,
        approximate_usage=False, failed=False, reported_cost_usd=0.001,
    )
    await record(priced, await reserve(priced))

    assert (await ledger.snapshot())["spent_usd"] == pytest.approx(0.0042)
    assert (await priced.snapshot())["spent_usd"] == pytest.approx(0.001 + 0.0005)


def test_reported_cost_reads_openrouter_usage_and_ignores_junk():
    from types import SimpleNamespace

    from infrastructure.llm_client import reported_cost

    assert reported_cost(SimpleNamespace(cost=2.34e-05)) == pytest.approx(2.34e-05)
    assert reported_cost({"cost_usd": 0.5}) == 0.5
    assert reported_cost(SimpleNamespace()) is None
    assert reported_cost({"cost": -1}) is None
    assert reported_cost({"cost": True}) is None


class _SlowWindowPostgres:
    """Durable storage whose transactions wait until released."""

    def __init__(self):
        self.open = 0
        self.most_open = 0
        self.release = asyncio.Event()

    @asynccontextmanager
    async def transaction(self):
        self.open += 1
        self.most_open = max(self.most_open, self.open)
        try:
            await self.release.wait()

            class Cursor:
                async def execute(self, query, params=None):
                    pass

                async def fetchone(self):
                    return {"spent_usd": 0, "reserved_usd": 0, "request_count": 0}

            yield Cursor()
        finally:
            self.open -= 1


@pytest.mark.unit
@pytest.mark.no_network
async def test_durable_calls_do_not_queue_behind_each_others_database_work():
    postgres = _SlowWindowPostgres()
    ledger = ExternalModelSpendingLedger(
        LLMSpendingBudgetSettings(
            limit_usd=1.0,
            fallback_pricing=LLMModelPricing(
                input_usd_per_million_tokens=1.0,
                output_usd_per_million_tokens=1.0,
            ),
        ),
        postgres_client=postgres,
    )
    calls = [
        asyncio.create_task(ledger.reserve(model="m", estimated_prompt_tokens=10)),
        asyncio.create_task(ledger.reserve(model="m", estimated_prompt_tokens=10)),
        asyncio.create_task(ledger.snapshot()),
    ]
    for _ in range(5):
        await asyncio.sleep(0)
    # The window row lock serializes admission in the database; in-process
    # callers all reach it instead of waiting on one another.
    assert postgres.most_open == 3
    postgres.release.set()
    await asyncio.gather(*calls)
