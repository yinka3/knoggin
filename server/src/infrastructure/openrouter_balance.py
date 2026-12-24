"""What OpenRouter says is left to spend, so Knoggin stops before it refuses.

Knoggin's own spending cap is the most it may spend. OpenRouter can only
lower that: the account's remaining credits, and any cap or budget on the
key itself. A call is admitted when its estimate fits both.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any, Awaitable, Callable

import httpx
from loguru import logger

from common.exceptions import LLMBudgetExceededError

# How long a fetched balance is trusted; spending in between is subtracted.
REFRESH_SECONDS = 60.0
# Where /credits and /key live, whichever OpenRouter API a caller uses.
OPENROUTER_API_BASE = "https://openrouter.ai/api/v1"
_TIMEOUT_SECONDS = 5.0

Fetch = Callable[[str, str], Awaitable[dict[str, Any]]]


async def fetch_openrouter_limits(base_url: str, api_key: str) -> dict[str, Any]:
    """Read /credits and /key. A part OpenRouter will not give (an org
    account's /credits needs a management key) comes back as None."""

    headers = {"Authorization": f"Bearer {api_key}"}
    root = base_url.rstrip("/")
    async with httpx.AsyncClient(timeout=_TIMEOUT_SECONDS) as http:
        async def read(path: str) -> dict[str, Any] | None:
            try:
                answer = await http.get(f"{root}/{path}", headers=headers)
                if answer.is_success:
                    return answer.json().get("data")
            except (httpx.HTTPError, ValueError, AttributeError):
                pass
            return None

        credits, key = await asyncio.gather(read("credits"), read("key"))
    return {"credits": credits, "key": key}


def _remaining(limits: dict[str, Any]) -> tuple[float | None, str | None]:
    """The lowest amount OpenRouter would still let this key spend."""

    found: list[tuple[float, str]] = []
    credits = limits.get("credits") or {}
    try:
        found.append((
            float(credits["total_credits"]) - float(credits["total_usage"]),
            "openrouter_credits",
        ))
    except (KeyError, TypeError, ValueError):
        pass
    key = limits.get("key") or {}
    # The budget that blocks first covers workspace and guardrail caps too;
    # older answers carry only the key's own limit.
    budget = key.get("effective_budget") or {}
    for value in (budget.get("remaining_usd"), key.get("limit_remaining")):
        if value is not None:
            try:
                found.append((float(value), "openrouter_key_limit"))
            except (TypeError, ValueError):
                continue
            break
    if not found:
        return None, None
    amount, source = min(found)
    return max(amount, 0.0), source


class OpenRouterBalance:
    def __init__(self, *, fetch: Fetch | None = None,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self._fetch = fetch
        self._clock = clock
        self._lock = asyncio.Lock()
        self._base_url = ""
        self._api_key = ""
        self._fetched_at: float | None = None
        self._fetched_remaining: float | None = None
        self._source: str | None = None
        # Spending since the fetch, which its numbers may not include yet.
        self._charged_total = 0.0
        self._charged_at_fetch = 0.0
        self._in_flight: dict[Any, float] = {}

    def configure(self, base_url: str, api_key: str) -> None:
        if (base_url, api_key) != (self._base_url, self._api_key):
            self._base_url, self._api_key = base_url, api_key
            self.refresh_soon()

    def uses_key(self, api_key: str) -> bool:
        """Whether this tracks the account behind `api_key`."""

        return bool(self._api_key) and self._api_key == api_key

    def refresh_soon(self) -> None:
        """Forget the fetched balance, as after OpenRouter refused a call."""

        self._fetched_at = None

    async def _current(self) -> tuple[float | None, str | None]:
        if not self._api_key:
            return None, None
        async with self._lock:
            now = self._clock()
            if self._fetched_at is None or now - self._fetched_at >= REFRESH_SECONDS:
                charged_before = self._charged_total
                try:
                    fetch = self._fetch or fetch_openrouter_limits
                    limits = await fetch(self._base_url, self._api_key)
                except Exception as exc:  # a balance we cannot read limits nothing
                    logger.debug("OpenRouter balance unavailable ({})", exc)
                    limits = {}
                self._fetched_remaining, self._source = _remaining(limits)
                self._fetched_at = now
                self._charged_at_fetch = charged_before
        if self._fetched_remaining is None:
            return None, None
        spent_since = self._charged_total - self._charged_at_fetch
        return max(self._fetched_remaining - spent_since, 0.0), self._source

    async def admit(self, token: Any, estimate_usd: float) -> None:
        """Hold `estimate_usd` for one call, or refuse it when OpenRouter
        could not cover it alongside the calls already running."""

        remaining, source = await self._current()
        if remaining is not None:
            held = sum(self._in_flight.values())
            if remaining <= 0 or held + estimate_usd > remaining:
                what = (
                    "OpenRouter account has too few credits left"
                    if source == "openrouter_credits"
                    else "OpenRouter key's spending limit is nearly used up"
                )
                raise LLMBudgetExceededError(
                    f"The {what} for this request (about ${remaining:.4f} left). "
                    "Add credits or raise the key's limit on OpenRouter.",
                    details={"limit_source": source, "remaining_usd": round(remaining, 8)},
                )
        self._in_flight[token] = max(estimate_usd, 0.0)

    def settle(self, token: Any, cost_usd: float) -> None:
        """Release a call's hold and count what it cost."""

        if self._in_flight.pop(token, None) is None:
            return  # never admitted here, or already settled
        self._charged_total += max(cost_usd, 0.0)

    async def snapshot(self) -> dict[str, Any] | None:
        remaining, source = await self._current()
        if remaining is None:
            return None
        return {
            "limit_source": source,
            "remaining_usd": round(max(remaining - sum(self._in_flight.values()), 0.0), 8),
        }
