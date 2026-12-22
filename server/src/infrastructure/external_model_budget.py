"""Shared reservation/accounting seam for external model providers."""

import asyncio
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from common.exceptions import ConfigurationError, LLMBudgetExceededError
from common.schema.settings import LLMModelPricing, LLMSpendingBudgetSettings
from common.utils.time_utils import get_now


@dataclass(frozen=True, slots=True)
class LLMUsageRecord:
    """One provider attempt recorded by the server-wide LLM service."""

    model: str
    prompt_tokens: int
    completion_tokens: int
    cost_usd: float
    approximate_usage: bool
    failed: bool
    recorded_at: datetime


@dataclass(frozen=True, slots=True)
class _BudgetReservation:
    token: Any
    reserved_cost_usd: float
    price: Any
    generation: int
    storage: str
    reset_key: str


class ExternalModelSpendingLedger:
    """Shared accounting with durable storage when PostgreSQL is available."""

    MAX_RECORDS = 10_000

    def __init__(
        self, settings: LLMSpendingBudgetSettings | None = None, *, postgres_client=None
    ) -> None:
        self._lock = asyncio.Lock()
        self._settings = settings or LLMSpendingBudgetSettings()
        self._spent_usd = 0.0
        self._reserved_usd = 0.0
        self._records: list[LLMUsageRecord] = []
        self._next_token = 0
        self._reset_key = self._settings.reset_key
        self._generation = 0
        self._postgres = postgres_client
        # Storage is an ownership decision, not a property of the current cap.
        # Keep uncapped calls durable too so later caps see the same balance.
        self._storage = "postgres" if postgres_client is not None else "memory"
        self._pending_reservations: dict[Any, _BudgetReservation] = {}
        self._listed_prices: dict[str, LLMModelPricing] = {}

    def set_listed_prices(self, prices: dict[str, LLMModelPricing]) -> None:
        """Prices the provider lists. Prices in settings still win."""

        self._listed_prices = prices

    async def update_settings(self, settings: LLMSpendingBudgetSettings) -> None:
        async with self._lock:
            self._replace_settings_unlocked(settings)

    def replace_settings_without_lock(
        self, settings: LLMSpendingBudgetSettings
    ) -> None:
        """Use only before the service enters an event loop."""

        self._replace_settings_unlocked(settings)

    def _replace_settings_unlocked(self, settings: LLMSpendingBudgetSettings) -> None:
        if settings.reset_key != self._reset_key:
            self._spent_usd = 0.0
            self._reserved_usd = 0.0
            self._records.clear()
            self._pending_reservations.clear()
            self._reset_key = settings.reset_key
            self._generation += 1
        self._settings = settings

    async def reserve(
        self,
        *,
        model: str,
        estimated_prompt_tokens: int,
        estimated_output_tokens: int | None = None,
    ) -> _BudgetReservation:
        if self._storage == "postgres":
            # The window row lock serializes admission, in every process; an
            # in-process lock as well would only queue each call behind
            # another's database round trip.
            return await self._reserve_durable(
                self._settings,
                generation=self._generation,
                model=model,
                estimated_prompt_tokens=estimated_prompt_tokens,
                estimated_output_tokens=estimated_output_tokens,
            )
        async with self._lock:
            limit = self._settings.limit_usd
            if limit is not None and self._spent_usd + self._reserved_usd >= limit:
                raise LLMBudgetExceededError(
                    "The configured global LLM spending budget has been reached. "
                    "Increase the limit or change its reset key before starting "
                    "new LLM-backed work.",
                    details=self._snapshot_unlocked(),
                )
            price = self._price_for(model)
            if limit is not None and price is None:
                raise ConfigurationError(
                    "The configured LLM spending budget has no price for model "
                    f"'{model}'. Add model_pricing for it or configure "
                    "fallback_pricing before starting LLM-backed work."
                )
            reserved_cost = self._cost_for(
                estimated_prompt_tokens,
                (
                    self._settings.reservation_output_tokens
                    if estimated_output_tokens is None
                    else estimated_output_tokens
                ),
                price,
            )
            # A request must fit before sending, as durable admission requires.
            if limit is not None and self._spent_usd + self._reserved_usd + reserved_cost > limit:
                raise LLMBudgetExceededError(
                    "The configured global LLM spending budget cannot cover this request.",
                    details=self._snapshot_unlocked(),
                )
            self._next_token += 1
            self._reserved_usd += reserved_cost
            reservation = _BudgetReservation(
                self._next_token,
                reserved_cost,
                price,
                self._generation,
                self._storage,
                self._reset_key,
            )
            self._pending_reservations[reservation.token] = reservation
            return reservation

    async def record(
        self,
        reservation: _BudgetReservation,
        *,
        model: str,
        prompt_tokens: int,
        completion_tokens: int,
        approximate_usage: bool,
        failed: bool,
        reported_cost_usd: float | None = None,
    ) -> None:
        """Record one attempt. A provider-reported cost is what was billed,
        so it wins over a price from settings."""

        if reservation.storage == "postgres":
            if self._postgres is None:
                raise RuntimeError("Durable reservation has no storage owner")
            await self._record_durable(
                reservation,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                reported_cost_usd=reported_cost_usd,
            )
            return
        async with self._lock:
            # A reset explicitly starts a new user-controlled accounting period.
            # Do not let an older in-flight request charge that new period.
            if reservation.generation != self._generation:
                return
            if self._pending_reservations.pop(reservation.token, None) is None:
                return  # Recovery may retry after an ambiguous completion.
            self._reserved_usd = max(
                0.0,
                self._reserved_usd - reservation.reserved_cost_usd,
            )
            cost = (
                reported_cost_usd
                if reported_cost_usd is not None
                else self._cost_for(prompt_tokens, completion_tokens, reservation.price)
            )
            self._spent_usd += cost
            self._records.append(
                LLMUsageRecord(
                    model=model,
                    prompt_tokens=max(prompt_tokens, 0),
                    completion_tokens=max(completion_tokens, 0),
                    cost_usd=cost,
                    approximate_usage=approximate_usage,
                    failed=failed,
                    recorded_at=get_now(),
                )
            )
            if len(self._records) > self.MAX_RECORDS:
                del self._records[: len(self._records) - self.MAX_RECORDS]

    def cost_of(
        self,
        reservation: _BudgetReservation,
        *,
        prompt_tokens: int,
        completion_tokens: int,
        reported_cost_usd: float | None = None,
    ) -> float:
        """What `record` charges for these numbers."""

        if reported_cost_usd is not None:
            return reported_cost_usd
        return self._cost_for(prompt_tokens, completion_tokens, reservation.price)

    async def release(self, reservation: _BudgetReservation) -> None:
        """Give back a reservation for a call that was never sent."""

        if reservation.storage == "postgres":
            if self._postgres is None:
                raise RuntimeError("Durable reservation has no storage owner")
            async with self._postgres.transaction() as cur:
                # Window first, as admission and recording lock it.
                await cur.execute(
                    "SELECT 1 FROM public.llm_budget_windows WHERE reset_key = %s FOR UPDATE",
                    (reservation.reset_key,),
                )
                await cur.execute(
                    "DELETE FROM public.llm_budget_reservations WHERE reservation_id = %s AND status = 'active' RETURNING reserved_usd",
                    (reservation.token,),
                )
                row = await cur.fetchone()
                if row is not None:
                    await cur.execute(
                        "UPDATE public.llm_budget_windows SET reserved_usd = GREATEST(0, reserved_usd - %s), updated_at = now() WHERE reset_key = %s",
                        (float(row["reserved_usd"]), reservation.reset_key),
                    )
            return
        async with self._lock:
            if reservation.generation != self._generation:
                return
            if self._pending_reservations.pop(reservation.token, None) is not None:
                self._reserved_usd = max(
                    0.0, self._reserved_usd - reservation.reserved_cost_usd
                )

    async def _reserve_durable(
        self,
        settings: LLMSpendingBudgetSettings,
        *,
        generation: int,
        model: str,
        estimated_prompt_tokens: int,
        estimated_output_tokens: int | None = None,
    ) -> _BudgetReservation:
        # `settings` is one snapshot: a settings change mid-admission must not
        # mix two limits or two reset keys.
        price = self._price_for(model, settings)
        if settings.limit_usd is not None and price is None:
            raise ConfigurationError(
                f"The configured LLM spending budget has no price for model '{model}'."
            )
        reserved = self._cost_for(
            estimated_prompt_tokens,
            settings.reservation_output_tokens
            if estimated_output_tokens is None
            else estimated_output_tokens,
            price,
        )
        reservation_id = str(uuid.uuid4())
        reset_key = settings.reset_key
        async with self._postgres.transaction() as cur:
            await cur.execute(
                "INSERT INTO public.llm_budget_windows (reset_key) VALUES (%s) ON CONFLICT DO NOTHING",
                (reset_key,),
            )
            await cur.execute(
                "SELECT spent_usd, reserved_usd FROM public.llm_budget_windows WHERE reset_key = %s FOR UPDATE",
                (reset_key,),
            )
            window = await cur.fetchone()
            await cur.execute(
                # Unsettled work may already have reached the provider. Charge
                # its estimate once rather than silently refunding it on expiry.
                """WITH expired AS (UPDATE public.llm_budget_reservations SET status = 'expired' WHERE reset_key = %s AND status = 'active' AND expires_at <= now() RETURNING reserved_usd) UPDATE public.llm_budget_windows SET reserved_usd = GREATEST(0, reserved_usd - COALESCE((SELECT sum(reserved_usd) FROM expired), 0)), spent_usd = spent_usd + COALESCE((SELECT sum(reserved_usd) FROM expired), 0), updated_at = now() WHERE reset_key = %s""",
                (reset_key, reset_key),
            )
            await cur.execute(
                "SELECT spent_usd, reserved_usd FROM public.llm_budget_windows WHERE reset_key = %s",
                (reset_key,),
            )
            window = await cur.fetchone()
            if settings.limit_usd is not None and (
                float(window["spent_usd"]) + float(window["reserved_usd"]) + reserved
                > settings.limit_usd
                or float(window["spent_usd"]) + float(window["reserved_usd"])
                >= settings.limit_usd
            ):
                raise LLMBudgetExceededError(
                    "The configured global LLM spending budget has been reached."
                )
            await cur.execute(
                "INSERT INTO public.llm_budget_reservations (reservation_id, reset_key, reserved_usd, expires_at, status) VALUES (%s, %s, %s, now() + interval '15 minutes', 'active')",
                (reservation_id, reset_key, reserved),
            )
            await cur.execute(
                "UPDATE public.llm_budget_windows SET reserved_usd = reserved_usd + %s, updated_at = now() WHERE reset_key = %s",
                (reserved, reset_key),
            )
        return _BudgetReservation(
            reservation_id, reserved, price, generation, self._storage, reset_key
        )

    async def _record_durable(
        self,
        reservation: _BudgetReservation,
        *,
        prompt_tokens: int,
        completion_tokens: int,
        reported_cost_usd: float | None = None,
    ) -> None:
        actual = (
            reported_cost_usd
            if reported_cost_usd is not None
            else self._cost_for(prompt_tokens, completion_tokens, reservation.price)
        )
        async with self._postgres.transaction() as cur:
            # Same lock order as reservation admission/expiry, including callers
            # in other processes: window first, then reservation rows.
            await cur.execute(
                "SELECT spent_usd, reserved_usd FROM public.llm_budget_windows WHERE reset_key = %s FOR UPDATE",
                (reservation.reset_key,),
            )
            await cur.execute(
                "SELECT reset_key, reserved_usd, status FROM public.llm_budget_reservations WHERE reservation_id = %s AND status IN ('active', 'expired') FOR UPDATE",
                (reservation.token,),
            )
            row = await cur.fetchone()
            if row is None:
                return
            await cur.execute(
                "UPDATE public.llm_budget_reservations SET status = 'recorded', recorded_at = now() WHERE reservation_id = %s",
                (reservation.token,),
            )
            if row["status"] == "expired":
                # Expiry already charged the estimate; swap it for the real cost.
                await cur.execute(
                    "UPDATE public.llm_budget_windows SET spent_usd = GREATEST(0, spent_usd - %s + %s), updated_at = now() WHERE reset_key = %s",
                    (float(row["reserved_usd"]), actual, row["reset_key"]),
                )
                return
            await cur.execute(
                "UPDATE public.llm_budget_windows SET reserved_usd = GREATEST(0, reserved_usd - %s), spent_usd = spent_usd + %s, updated_at = now() WHERE reset_key = %s",
                (float(row["reserved_usd"]), actual, row["reset_key"]),
            )

    async def snapshot(self) -> dict[str, Any]:
        if self._storage == "postgres":
            settings = self._settings
            async with self._postgres.transaction() as cur:
                await cur.execute(
                    "SELECT spent_usd, reserved_usd FROM public.llm_budget_windows WHERE reset_key = %s",
                    (settings.reset_key,),
                )
                row = await cur.fetchone()
                await cur.execute(
                    "SELECT count(*) AS request_count FROM public.llm_budget_reservations WHERE reset_key = %s AND status = 'recorded'",
                    (settings.reset_key,),
                )
                count = await cur.fetchone()
            return self._snapshot_values(
                float(row["spent_usd"]) if row else 0,
                float(row["reserved_usd"]) if row else 0,
                int(count["request_count"]),
                settings=settings,
            )
        async with self._lock:
            return self._snapshot_unlocked()

    def _snapshot_unlocked(self) -> dict[str, Any]:
        return self._snapshot_values(
            self._spent_usd, self._reserved_usd, len(self._records)
        )

    def _snapshot_values(self, spent_usd, reserved_usd, request_count, *, settings=None):
        limit = (settings or self._settings).limit_usd
        return {
            "configured_limit_usd": limit,
            "spent_usd": round(spent_usd, 8),
            "reserved_usd": round(reserved_usd, 8),
            "remaining_usd": (
                None
                if limit is None
                else round(max(limit - spent_usd - reserved_usd, 0.0), 8)
            ),
            "request_count": request_count,
            "enforced": limit is not None,
        }

    def _price_for(self, model: str, settings: LLMSpendingBudgetSettings | None = None):
        settings = settings or self._settings
        return (
            settings.model_pricing.get(model)
            or self._listed_prices.get(model)
            or settings.fallback_pricing
        )

    @staticmethod
    def _cost_for(prompt_tokens: int, completion_tokens: int, price) -> float:
        if price is None:
            return 0.0
        return (
            (max(prompt_tokens, 0) * price.input_usd_per_million_tokens)
            + (max(completion_tokens, 0) * price.output_usd_per_million_tokens)
        ) / 1_000_000
