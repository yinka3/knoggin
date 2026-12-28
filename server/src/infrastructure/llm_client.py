import asyncio
import json
import math
import os
import re
import time
from contextlib import aclosing, asynccontextmanager
from typing import (
    Any,
    AsyncIterator,
    Dict,
    List,
    Optional,
    Sequence,
    TypeVar,
    Union,
)

import httpx
import instructor
import tiktoken
from instructor.core import AsyncInstructor, InstructorRetryException
from instructor.core.hooks import Hooks
from loguru import logger
from openai import (
    APIConnectionError,
    APIStatusError,
    APITimeoutError,
    AsyncOpenAI,
    RateLimitError,
)

from common.api_keys import is_openrouter_url, llm_api_key, second_server_api_key
from common.exceptions import (
    ConfigurationError,
    LLMBudgetExceededError,
    LLMContextTruncatedError,
    LLMProviderError,
    LLMRefusalError,
    LLMResponseError,
)
from common.schema.agent.stream import (
    InternalAgentStreamEvent,
    StreamToolCall,
    StreamUsage,
)
from common.schema.settings import (
    LLMModelPricing,
    LLMSettings,
    LLMSpendingBudgetSettings,
)
from infrastructure.external_model_budget import (
    ExternalModelSpendingLedger,
    _BudgetReservation,
)
from infrastructure.openrouter_balance import OpenRouterBalance

OPENROUTER_BASE_URL = "https://openrouter.ai/api/v1"
# Overrides llm.base_url without saving it to knoggin.yml, so the API in Compose
# can reach its model server by service name while a run outside Docker shares
# the same settings file.
LLM_BASE_URL_ENV = "KNOGGIN_LLM_BASE_URL"
TRANSPORT_RETRIES = 3
VALIDATION_RETRIES = 3
TRACE_MAX_CHARS = 20_000
CLIENT_SHUTDOWN_TIMEOUT = 5.0
# Providers reject a thinking budget under 1024; keep room for the answer.
# An apology where JSON was asked for: the standard refusal of OpenAI models.
_REFUSAL_TEXT = re.compile(r"\s*(I'm sorry|I’m sorry|I am sorry|I can't|I can’t|I cannot)\b")
_MIN_THINKING_TOKENS = 1024
_MIN_ANSWER_TOKENS = 512
ResponseT = TypeVar("ResponseT")


# A system prompt is one string or ordered parts, most reusable first.
SystemPrompt = Union[str, Sequence[str]]


def base_url_override() -> str | None:
    return os.environ.get(LLM_BASE_URL_ENV, "").strip() or None


def effective_base_url(configured: str | None) -> str:
    return base_url_override() or configured or OPENROUTER_BASE_URL


def local_thinking_warning(base_url: str | None, thinking: str) -> str | None:
    if thinking != "provider_default" or is_openrouter_url(base_url or OPENROUTER_BASE_URL):
        return None
    return (
        "llm.thinking is provider_default: the local model may think on every "
        "agent step and memory call, so responses will be several times slower. "
        "Use planning_only for faster responses."
    )


def _reported_window(row: Any) -> int | None:
    # OpenRouter says context_length; vLLM says max_model_len.
    for key in ("context_length", "max_model_len", "context_window"):
        value = getattr(row, key, None)
        if isinstance(value, int) and value > 0:
            return value
    return None


def _listed_parameters(row: Any) -> frozenset[str] | None:
    # OpenRouter lists the request parameters each model accepts.
    values = getattr(row, "supported_parameters", None)
    if not isinstance(values, list):
        return None
    return frozenset(str(value) for value in values)


def _quiet_effort(row: Any) -> str | None:
    """The reasoning effort that keeps a listed model from thinking, or None
    to send no effort.

    OpenRouter lists a reasoning model's efforts highest first. Most models
    think at a default effort unless told otherwise. A model whose thinking is
    mandatory rejects "none", so it gets its lowest effort instead. A model
    that exposes no effort choice, or does not think by default, is left alone.
    """
    reasoning = getattr(row, "reasoning", None)
    if not isinstance(reasoning, dict) or "supported_efforts" not in reasoning:
        return None
    efforts = reasoning["supported_efforts"]
    mandatory = reasoning.get("mandatory") is True
    if efforts is None:  # every gateway effort is accepted
        return None if mandatory else "none"
    if not isinstance(efforts, list) or not efforts:
        return None
    if "none" in efforts and not mandatory:
        return "none"
    if mandatory or reasoning.get("default_enabled") is not False:
        return str(efforts[-1])
    return None


def _listed_price(row: Any) -> LLMModelPricing | None:
    # OpenRouter lists USD per token as strings; -1 means priced per request.
    pricing = getattr(row, "pricing", None)
    if not isinstance(pricing, dict):
        return None
    try:
        prompt = float(pricing["prompt"])
        completion = float(pricing["completion"])
    except (KeyError, TypeError, ValueError):
        return None
    if not (math.isfinite(prompt) and math.isfinite(completion)) or prompt < 0 or completion < 0:
        return None
    return LLMModelPricing(
        input_usd_per_million_tokens=prompt * 1_000_000,
        output_usd_per_million_tokens=completion * 1_000_000,
    )


def system_text(system: SystemPrompt) -> str:
    return system if isinstance(system, str) else "".join(system)


def reported_cost(usage: Any) -> float | None:
    """The cost in USD the provider billed for one call, when it says.
    OpenRouter reports it, cache discounts included; local servers do not."""

    value = usage.get("cost_usd", usage.get("cost")) if isinstance(usage, dict) else getattr(usage, "cost", None)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) and value >= 0 else None


def _keep_usage(kept: list[Any]):
    """An Instructor hook that keeps each raw response's usage in `kept`."""

    def keep(response: Any) -> None:
        kept.append(getattr(response, "usage", None))

    return keep


def _attempt_usage(kept: list[Any], completion: Any) -> Any:
    """The provider's own usage for one structured request, cost included,
    or Instructor's total when no raw response was seen."""

    if kept and kept[-1] is not None:
        return kept[-1]
    return getattr(completion, "usage", None)


def prompt_cache_tokens(usage: Any) -> tuple[int, int]:
    """Return (tokens read from the prompt cache, tokens written to it).

    Some providers (Gemini via OpenRouter) count a cache write inside
    ``cached_tokens`` and report it again as ``cache_write_tokens``; only the
    remainder was actually read from the cache.
    """

    if isinstance(usage, dict):
        if "cached_prompt_tokens" in usage:
            return (
                int(usage["cached_prompt_tokens"] or 0),
                int(usage.get("cache_write_tokens") or 0),
            )
        details = usage.get("prompt_tokens_details") or {}
        if not isinstance(details, dict):
            return 0, 0
        cached, written = details.get("cached_tokens"), details.get("cache_write_tokens")
    else:
        details = getattr(usage, "prompt_tokens_details", None)
        cached = getattr(details, "cached_tokens", 0) if details is not None else 0
        written = getattr(details, "cache_write_tokens", 0) if details is not None else 0
    cached = cached if isinstance(cached, int) else 0
    written = written if isinstance(written, int) else 0
    return max(cached - written, 0), written


# After a failed model-list fetch, calls skip it for this long.
_MODEL_LIST_RETRY_SECONDS = 60.0



def service_arguments(settings: LLMSettings) -> dict[str, Any]:
    """LLMService's arguments for these settings, its key and servers included."""

    return {
        "api_key": llm_api_key(effective_base_url(settings.base_url)),
        "base_url": settings.base_url,
        "agent_model": settings.agent_model,
        "extraction_model": settings.extraction_model,
        "merge_model": settings.merge_model,
        "utility_model": settings.utility_model,
        "spending_budget": settings.spending_budget,
        "request_timeout_seconds": settings.request_timeout_seconds,
        "thinking": settings.thinking,
        "planning_thinking_tokens": settings.planning_thinking_tokens,
        "step_thinking_tokens": settings.step_thinking_tokens,
        "second_server_url": settings.second_server_url,
        "second_server_models": settings.second_server_models(),
    }

class LLMService:
    @property
    def spending_ledger(self) -> ExternalModelSpendingLedger:
        """The shared server-wide ledger, also used by optional JEV requests."""
        return self._spending_ledger

    @property
    def openrouter_balance(self) -> OpenRouterBalance:
        """OpenRouter's remaining balance, shared with JEV on the same key."""
        return self._openrouter_balance

    def __init__(
        self,
        api_key: str = None,
        base_url: str = None,
        trace_logger: Optional[Any] = None,
        agent_model: str = "google/gemini-3-flash-preview",
        extraction_model: str = "anthropic/claude-haiku-5.5",
        merge_model: str = "anthropic/claude-haiku-5.5",
        utility_model: str | None = None,
        spending_budget: LLMSpendingBudgetSettings | None = None,
        postgres_client=None,
        request_timeout_seconds: float = 300.0,
        thinking: str = "planning_only",
        planning_thinking_tokens: int = 4_096,
        step_thinking_tokens: int = 1_024,
        second_server_url: str | None = None,
        second_server_models: frozenset[str] = frozenset(),
        _second_server: bool = False,
    ):
        # The service for second_server_url is an LLMService of its own, made
        # by this one; its address and key never come from the environment's
        # base_url settings.
        self._is_second_server = _second_server
        # Calls whose model is one of second_server_models go to this service.
        self._second: LLMService | None = None
        self._second_models: frozenset[str] = frozenset()
        self._second_retirements: set[asyncio.Task] = set()
        self._api_key = (api_key or "").strip()
        self._base_url = self._server_url(base_url)
        self._is_openrouter = is_openrouter_url(self._base_url)
        self._request_timeout_seconds = request_timeout_seconds
        self._thinking = thinking
        self._thinking_tokens = {
            "high": planning_thinking_tokens,
            "medium": step_thinking_tokens,
        }
        self._trace = trace_logger
        self._agent_model = agent_model
        self._extraction_model = extraction_model
        self._merge_model = merge_model
        self._utility_model = utility_model
        self._spending_budget = spending_budget
        self._postgres_client = postgres_client
        self._spending_ledger = ExternalModelSpendingLedger(
            spending_budget, postgres_client=postgres_client
        )
        # OpenRouter's own limits; they can only lower Knoggin's cap.
        self._openrouter_balance = OpenRouterBalance()
        if self._is_openrouter:
            self._openrouter_balance.configure(self._base_url, self._api_key)
        self._client = None
        self._raw_client = None
        self._tokenizer = None
        self._retired_clients: set[AsyncOpenAI] = set()
        self._retirement_tasks: dict[AsyncOpenAI, asyncio.Task] = {}
        # Budget updates scheduled from synchronous settings callbacks; kept so
        # they are not garbage-collected mid-run and their errors are logged.
        self._budget_update_tasks: set[asyncio.Task] = set()
        # Process-lifetime prompt cache counters per model, for visibility.
        self._prompt_cache: dict[str, dict[str, int]] = {}
        self._client_usage: dict[AsyncOpenAI, int] = {}
        # Context sizes from the provider's model list, fetched once.
        self._listed_windows: dict[str, int | None] | None = None
        # One fetch at a time, and none for a while after a failure: during an
        # outage every call would otherwise wait on its own models.list().
        self._model_list_lock = asyncio.Lock()
        self._model_list_retry_at = 0.0
        self._listed_parameters: dict[str, frozenset[str]] | None = None
        self._quiet_efforts: dict[str, str] = {}
        self._serves_ollama_ps: bool | None = None
        self._active_requests: set[asyncio.Task] = set()
        self._closed = False
        self._close_lock = asyncio.Lock()

        if self._api_key or not self._is_openrouter:
            self._raw_client, self._client = self._build_clients(
                self._api_key,
                self._base_url,
                self._request_timeout_seconds,
            )

            if self.thinking_warning:
                logger.warning(self.thinking_warning)
            provider_label = "OpenRouter" if self._is_openrouter else self._base_url
            logger.info(
                f"LLMService initialized ({provider_label}) | "
                f"extraction={extraction_model} | merge={merge_model} | "
                f"utility={self.utility_model} | agent={agent_model}"
            )
        else:
            logger.warning("LLMService initialized without API key")

        self._set_second_server(second_server_url, second_server_models)

    @classmethod
    def from_settings(
        cls,
        settings: LLMSettings,
        *,
        postgres_client=None,
        trace_logger: Optional[Any] = None,
    ) -> "LLMService":
        return cls(
            **service_arguments(settings),
            trace_logger=trace_logger,
            postgres_client=postgres_client,
        )

    def _server_url(self, configured: str | None) -> str:
        if self._is_second_server:
            return configured or ""
        return effective_base_url(configured)

    def _server_key(self, base_url: str) -> str:
        return second_server_api_key() if self._is_second_server else llm_api_key(base_url)

    def _set_second_server(self, url: str | None, models: frozenset[str]) -> None:
        """Start, keep or stop the service for second_server_url."""

        self._second_models = frozenset(models) if url else frozenset()
        current = self._second
        if current is not None and current._base_url == url:
            return
        self._second = None
        if url:
            self._second = LLMService(
                api_key=second_server_api_key(),
                base_url=url,
                trace_logger=self._trace,
                agent_model=self._agent_model,
                extraction_model=self._extraction_model,
                merge_model=self._merge_model,
                utility_model=self._utility_model,
                # Its own ledger over the same database, so both count against
                # one limit, while its model list prices only its own models.
                spending_budget=self._spending_budget,
                postgres_client=self._postgres_client,
                request_timeout_seconds=self._request_timeout_seconds,
                thinking=self._thinking,
                planning_thinking_tokens=self._thinking_tokens["high"],
                step_thinking_tokens=self._thinking_tokens["medium"],
                _second_server=True,
            )
            logger.info(
                f"LLMService: second server {url} runs "
                f"{', '.join(sorted(self._second_models)) or 'no models yet'}"
            )
        if current is not None:
            self._retire_second(current)

    def _retire_second(self, service: "LLMService") -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return  # no loop to close it on; its clients close with the process
        task = loop.create_task(service.close(), name="llm-second-server-retirement")
        self._second_retirements.add(task)
        task.add_done_callback(self._second_retirements.discard)

    def _route(self, model: str) -> "LLMService | None":
        """The second server's service, when this model runs there."""

        if self._second is not None and model in self._second_models:
            return self._second
        return None

    @staticmethod
    def _build_clients(
        api_key: str,
        base_url: str,
        timeout_seconds: float,
    ) -> tuple[AsyncOpenAI, AsyncInstructor]:
        client = AsyncOpenAI(
            base_url=base_url,
            # Local OpenAI-compatible servers (Ollama, LM Studio, vLLM) need no
            # key, but the client requires a value.
            api_key=api_key or "no-key-required",
            timeout=timeout_seconds,
            max_retries=0,
        )
        # Instructor applies the client's mode itself; a per-call ``mode``
        # kwarg is passed twice and rejected before any request is sent.
        return client, instructor.from_openai(client, mode=instructor.Mode.JSON)

    async def load_tokenizer(self):
        """Load tiktoken encoding for token estimation."""
        if self._tokenizer:
            return

        try:
            self._tokenizer = tiktoken.get_encoding("cl100k_base")
            logger.info("Tiktoken loaded (cl100k_base)")
        except Exception as e:
            logger.warning(f"Failed to load tiktoken: {e}")

    @property
    def agent_model(self) -> str:
        return self._agent_model

    @property
    def extraction_model(self) -> str:
        return self._extraction_model

    @property
    def merge_model(self) -> str:
        return self._merge_model

    @property
    def utility_model(self) -> str:
        """The model for short jobs the user waits on; the extraction model
        when none is set. Callers send reasoning="off" with it."""
        return self._utility_model or self._extraction_model

    async def spending_snapshot(self) -> dict[str, Any]:
        """Return bounded server-wide LLM spend and reservation state."""

        snapshot = await self._spending_ledger.snapshot()
        # What OpenRouter still allows, when it says; None otherwise.
        snapshot["provider"] = (
            await self._openrouter_balance.snapshot() if self._is_openrouter else None
        )
        snapshot["prompt_cache"] = {
            model: {
                **counts,
                "hit_rate": round(
                    counts["cached_prompt_tokens"] / counts["prompt_tokens"], 4
                ) if counts["prompt_tokens"] else 0.0,
            }
            for model, counts in sorted({
                **self._prompt_cache,
                **(self._second._prompt_cache if self._second is not None else {}),
            }.items())
        }
        return snapshot

    @property
    def is_configured(self) -> bool:
        return bool(not self._closed and self._client and self._raw_client)

    def _get_clients(self) -> tuple[AsyncOpenAI, AsyncInstructor]:
        if self._closed:
            raise ConfigurationError("LLM service has been closed")
        if not self.is_configured:
            raise ConfigurationError(
                "LLM API key not configured. "
                "Please add your API key in Settings > Configuration."
            )
        return self._raw_client, self._client

    def _retire_client(self, client: Optional[AsyncOpenAI]) -> None:
        if client is None:
            return
        self._retired_clients.add(client)
        if self._client_usage.get(client, 0) > 0:
            return
        self._schedule_client_retirement(client)

    def _schedule_client_retirement(self, client: AsyncOpenAI) -> None:
        if client in self._retirement_tasks:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        task = loop.create_task(
            self._close_retired_client(client),
            name="llm-client-retirement",
        )
        self._retirement_tasks[client] = task
        task.add_done_callback(
            lambda _task, retired=client: self._retirement_tasks.pop(
                retired,
                None,
            )
        )

    async def _close_retired_client(self, client: AsyncOpenAI) -> None:
        try:
            await client.close()
        except Exception as exc:
            logger.warning(f"Failed to close retired LLM client: {exc}")
        else:
            self._retired_clients.discard(client)

    @asynccontextmanager
    async def _client_snapshot(self):
        raw_client, instructor_client = self._get_clients()
        self._client_usage[raw_client] = self._client_usage.get(raw_client, 0) + 1
        request_task = asyncio.current_task()
        if request_task is not None:
            self._active_requests.add(request_task)
        try:
            yield raw_client, instructor_client
        finally:
            remaining = self._client_usage.get(raw_client, 1) - 1
            if remaining > 0:
                self._client_usage[raw_client] = remaining
            else:
                self._client_usage.pop(raw_client, None)
                if raw_client in self._retired_clients:
                    self._schedule_client_retirement(raw_client)
            if request_task is not None:
                self._active_requests.discard(request_task)

    def update_settings(self, settings: LLMSettings) -> None:
        if self._closed:
            raise RuntimeError("Cannot update a closed LLM service")

        base_url = self._server_url(settings.base_url)
        api_key = self._server_key(base_url)
        connection_changed = (
            api_key != self._api_key
            or base_url != self._base_url
            or settings.request_timeout_seconds != self._request_timeout_seconds
        )

        replacement_raw = self._raw_client
        replacement_instructor = self._client
        if connection_changed:
            if api_key or not is_openrouter_url(base_url):
                replacement_raw, replacement_instructor = self._build_clients(
                    api_key,
                    base_url,
                    settings.request_timeout_seconds,
                )
            else:
                replacement_raw = None
                replacement_instructor = None

        previous_raw = self._raw_client
        self._api_key = api_key
        self._base_url = base_url
        self._is_openrouter = is_openrouter_url(self._base_url)
        self._request_timeout_seconds = settings.request_timeout_seconds
        self._thinking_tokens = {
            "high": settings.planning_thinking_tokens,
            "medium": settings.step_thinking_tokens,
        }
        if settings.thinking != self._thinking:
            self._thinking = settings.thinking
            if self.thinking_warning:
                logger.warning(self.thinking_warning)

        if connection_changed:
            self._raw_client = replacement_raw
            self._client = replacement_instructor
            self._listed_windows = None
            self._listed_parameters = None
            self._model_list_retry_at = 0.0
            self._spending_ledger.set_listed_prices({})
            self._openrouter_balance.configure(
                *((self._base_url, self._api_key) if self._is_openrouter else ("", ""))
            )
            self._serves_ollama_ps = None
            self._retire_client(previous_raw)
            logger.info(f"LLMService: API configuration updated ({self._base_url})")

        if settings.agent_model != self._agent_model:
            logger.info(
                f"LLMService: agent model {self._agent_model} -> {settings.agent_model}"
            )
            self._agent_model = settings.agent_model

        if settings.extraction_model != self._extraction_model:
            logger.info(
                f"LLMService: extraction model {self._extraction_model} -> "
                f"{settings.extraction_model}"
            )
            self._extraction_model = settings.extraction_model

        if settings.merge_model != self._merge_model:
            logger.info(
                f"LLMService: merge model {self._merge_model} -> {settings.merge_model}"
            )
            self._merge_model = settings.merge_model

        if settings.utility_model != self._utility_model:
            logger.info(
                f"LLMService: utility model {self.utility_model} -> "
                f"{settings.utility_model or settings.extraction_model}"
            )
            self._utility_model = settings.utility_model

        self._spending_budget = settings.spending_budget
        self._schedule_budget_settings_update(settings.spending_budget)

        if self._is_second_server:
            return
        url = settings.second_server_url
        self._set_second_server(url, settings.second_server_models())
        if self._second is not None:
            self._second.update_settings(
                settings.model_copy(update={"base_url": url, "second_server_url": None})
            )

    def _schedule_budget_settings_update(
        self,
        settings: LLMSpendingBudgetSettings,
    ) -> None:
        """Apply hot-reloaded budget policy without requiring an async callback."""

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._spending_ledger.replace_settings_without_lock(settings)
            return
        task = loop.create_task(
            self._spending_ledger.update_settings(settings),
            name="llm-spending-budget-update",
        )
        self._budget_update_tasks.add(task)
        task.add_done_callback(self._budget_update_finished)

    def _budget_update_finished(self, task: asyncio.Task) -> None:
        self._budget_update_tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            logger.opt(exception=task.exception()).error(
                "Could not apply the new LLM spending budget"
            )

    def _system_message(self, system: SystemPrompt) -> Dict[str, Any]:
        """Mark reusable system text for provider prompt caching.

        OpenRouter forwards explicit cache markers to providers that need them
        (Gemini, Anthropic). Callers keep per-step text out of the system
        message, because Gemini caches it as one unit. Other OpenAI-compatible
        servers (Ollama, vLLM) get one string in the same order, which still
        lets them reuse the identical prompt start.
        """

        parts = [system] if isinstance(system, str) else [part for part in system if part]
        if not self._is_openrouter:
            return {"role": "system", "content": "".join(parts)}
        return {
            "role": "system",
            "content": [
                {"type": "text", "text": part, "cache_control": {"type": "ephemeral"}}
                for part in parts
            ],
        }

    @property
    def thinking_warning(self) -> str | None:
        """Explain the cost of letting a local server think on every step."""

        return local_thinking_warning(self._base_url, self._thinking) or (
            self._second.thinking_warning if self._second is not None else None
        )

    def _request_options(
        self,
        model: str,
        *,
        temperature: float,
        reasoning: Optional[str],
        max_completion_tokens: int | None = None,
    ) -> Dict[str, Any]:
        """Sampling and provider fields this model accepts.

        OpenRouter is asked to require every sent parameter, so one the model
        rejects (newer Anthropic models take no temperature) leaves no
        provider at all. A model the list does not describe gets them all.
        """

        supported = (self._listed_parameters or {}).get(model)
        options: Dict[str, Any] = {}
        if supported is None or "temperature" in supported:
            options["temperature"] = temperature
        if max_completion_tokens is not None:
            options["max_completion_tokens"] = max_completion_tokens
        takes_reasoning = supported is None or "reasoning" in supported
        if not takes_reasoning:
            reasoning = None
        if extra_body := self._provider_extra_body(
            reasoning, max_completion_tokens, model=model if takes_reasoning else None
        ):
            options["extra_body"] = extra_body
        return options

    def _provider_extra_body(
        self,
        reasoning: Optional[str],
        max_completion_tokens: int | None = None,
        *,
        model: str | None = None,
    ) -> Dict[str, Any] | None:
        """Provider-specific request fields, including thinking control."""

        if self._is_openrouter:
            return self._openrouter_extra_body(
                reasoning, max_completion_tokens, model=model
            )
        # Local servers expose thinking only as on/off via reasoning_effort.
        if reasoning == "off" or self._thinking == "off" or (
            self._thinking == "planning_only" and reasoning != "high"
        ):
            return {"reasoning_effort": "none"}
        return None

    def _openrouter_extra_body(
        self,
        reasoning: Optional[str] = "low",
        max_completion_tokens: int | None = None,
        *,
        model: str | None = None,
    ) -> Dict[str, Any]:
        """Extra body parameters for OpenRouter.

        "high" and "medium" think within their token budgets. Every other call,
        and every call when thinking is off, asks a listed reasoning model not
        to think, because a model sent no effort usually thinks at its default.
        provider_default leaves those calls to the provider's default, except
        "off", which utility-model calls send: they never think.
        """
        body: Dict[str, Any] = {
            "provider": {"require_parameters": True},
        }
        if reasoning not in (None, "low", "off"):
            if reasoning not in self._thinking_tokens:
                raise ValueError(f"Unsupported reasoning level: {reasoning}")
            budget = self._thinking_tokens[reasoning]
            # Thinking counts against the reply cap; a budget over it is rejected.
            # Leave room for the answer, and skip thinking below the 1024 minimum.
            if max_completion_tokens is not None:
                budget = min(budget, max_completion_tokens - _MIN_ANSWER_TOKENS)
            if self._thinking != "off" and budget >= _MIN_THINKING_TOKENS:
                body["reasoning"] = {"max_tokens": budget}
                return body
        if (reasoning == "off" or self._thinking != "provider_default") and model is not None:
            if effort := self._quiet_efforts.get(model):
                body["reasoning"] = {"effort": effort}
        return body

    async def context_window(self, model: str) -> int | None:
        """The model's context size in tokens, or None when the provider
        does not say. Ollama reports the size it actually serves only while
        the model is loaded, so that answer is read fresh each time."""

        if (second := self._route(model)) is not None:
            return await second.context_window(model)
        client = self._raw_client
        if client is None:
            return None
        if not self._is_openrouter and self._serves_ollama_ps is not False:
            loaded = await self._ollama_loaded_window(model)
            if loaded is not None:
                return loaded
        await self._load_model_list()
        return (self._listed_windows or {}).get(model)

    async def _load_model_list(self) -> None:
        """Fetch the provider's model list once: context sizes and prices."""

        if self._listed_windows is not None or time.monotonic() < self._model_list_retry_at:
            return
        async with self._model_list_lock:
            client = self._raw_client
            if (
                client is None
                or self._listed_windows is not None
                or time.monotonic() < self._model_list_retry_at
            ):
                return  # another caller fetched it, or just failed to
            try:
                page = await client.models.list()
            except Exception as exc:
                self._model_list_retry_at = time.monotonic() + _MODEL_LIST_RETRY_SECONDS
                logger.debug("LLMService: model list unavailable ({})", exc)
                return
            self._store_model_list(page)

    def _store_model_list(self, page) -> None:
        self._listed_windows = {
            str(row.id): _reported_window(row) for row in page.data
        }
        self._listed_parameters = {
            str(row.id): params
            for row in page.data
            if (params := _listed_parameters(row)) is not None
        }
        self._quiet_efforts = {
            str(row.id): effort for row in page.data if (effort := _quiet_effort(row))
        }
        prices = {str(row.id): price for row in page.data if (price := _listed_price(row))}
        self._spending_ledger.set_listed_prices(prices)

    async def _ollama_loaded_window(self, model: str) -> int | None:
        root = self._base_url.rstrip("/").removesuffix("/v1")
        try:
            async with httpx.AsyncClient(timeout=2.0) as http:
                response = await http.get(f"{root}/api/ps")
            response.raise_for_status()
            rows = response.json()["models"]
        except Exception:
            # Not Ollama (or not reachable); stop asking until the URL changes.
            if self._serves_ollama_ps is None:
                self._serves_ollama_ps = False
            return None
        self._serves_ollama_ps = True
        names = {model, f"{model}:latest"}
        for row in rows:
            if row.get("name") in names or row.get("model") in names:
                value = row.get("context_length")
                return value if isinstance(value, int) and value > 0 else None
        return None

    def count_tokens(self, text: str) -> int:
        if not text:
            return 0
        if not self._tokenizer:
            # Fallback to rough estimation if tokenizer failed to load
            return (len(text) + 3) // 4
        # Messages may quote a control token such as <|endoftext|>; it is text here.
        return len(self._tokenizer.encode(text, disallowed_special=()))

    def count_tokens_batch(self, texts: list[str]) -> list[int]:
        """Count independent rendered prefixes with the same tokenizer rule."""
        if not self._tokenizer:
            return [(len(value) + 3) // 4 for value in texts]
        return [
            len(tokens)
            for tokens in self._tokenizer.encode_batch(
                texts, num_threads=4, disallowed_special=()
            )
        ]

    async def _reserve_external_attempt(
        self,
        *,
        model: str,
        system: str,
        user: str,
        additional_prompt_tokens: int = 0,
    ) -> _BudgetReservation:
        if self._is_openrouter:
            await self._load_model_list()
        reservation = await self._spending_ledger.reserve(
            model=model,
            estimated_prompt_tokens=(
                self.count_tokens(f"{system}\n{user}")
                + max(additional_prompt_tokens, 0)
            ),
        )
        if self._is_openrouter:
            try:
                await self._openrouter_balance.admit(
                    reservation.token, reservation.reserved_cost_usd
                )
            except BaseException:
                await self._spending_ledger.release(reservation)
                raise
        return reservation

    @staticmethod
    def _may_be_billed(exc: BaseException | None, *, responded: bool = False) -> bool:
        """Whether a failed attempt may still be billed by the provider."""

        if responded or exc is None:
            return True  # an answer arrived, or the attempt was stopped
        if isinstance(exc, (asyncio.CancelledError, GeneratorExit, APITimeoutError)):
            return True  # sent, and possibly processed
        return False  # refused (4xx, 429) or never reached the provider

    # What OpenRouter's 402 means, by the limit it names.
    _OPENROUTER_REFUSALS = {
        "openrouter_credits": (
            "OpenRouter refused the request: the account is out of credits. "
            "Add credits on OpenRouter."
        ),
        "openrouter_key_limit": (
            "OpenRouter refused the request: this key's spending limit is used up. "
            "Raise the key's limit on OpenRouter."
        ),
        "openrouter_in_flight_budget": (
            "OpenRouter refused the request: requests already running would use up "
            "the remaining budget. Try again once they finish."
        ),
    }

    def _credit_refusal(self, exc: BaseException) -> LLMBudgetExceededError | None:
        """OpenRouter answers 402 when credits or a spending limit ran out;
        no retry can succeed, so it ends the call as a spent budget."""

        if not (
            self._is_openrouter
            and isinstance(exc, APIStatusError)
            and exc.status_code == 402
        ):
            return None
        self._openrouter_balance.refresh_soon()
        body = getattr(exc, "body", None)
        error = body.get("error", body) if isinstance(body, dict) else None
        metadata = error.get("metadata") if isinstance(error, dict) else None
        source = metadata.get("limit_source") if isinstance(metadata, dict) else None
        return LLMBudgetExceededError(
            self._OPENROUTER_REFUSALS.get(
                source,
                "OpenRouter refused the request for lack of credits (HTTP 402).",
            ),
            details={"limit_source": source or "unknown"},
        )

    async def _record_external_attempt(
        self,
        reservation: _BudgetReservation,
        *,
        model: str,
        system: str,
        user: str,
        content: str = "",
        provider_usage: Any = None,
        failed: bool,
        billable: bool = False,
        additional_prompt_tokens: int = 0,
        aac_budget: Any = None,
    ) -> None:
        """Record one attempt against the spending ledger.

        A failed attempt without provider usage costs nothing unless
        `billable`: the provider may have processed it (it answered, timed
        out after the request was sent, or the run was stopped mid-request),
        so it is charged the estimate, as a spending cap must over-count
        rather than under-count.
        """
        declared_approximate = None
        if isinstance(provider_usage, dict):
            prompt_tokens = provider_usage.get("prompt_tokens")
            completion_tokens = provider_usage.get("completion_tokens")
            declared_approximate = provider_usage.get("approximate")
        else:
            prompt_tokens = getattr(provider_usage, "prompt_tokens", None)
            completion_tokens = getattr(provider_usage, "completion_tokens", None)
        approximate = (
            bool(declared_approximate)
            if declared_approximate is not None
            else prompt_tokens is None or completion_tokens is None
        )
        if approximate and failed and not billable:
            # Refused or never received: the provider bills nothing.
            prompt_tokens = completion_tokens = 0
        elif approximate:
            prompt_tokens = (
                self.count_tokens(f"{system}\n{user}")
                + max(additional_prompt_tokens, 0)
            )
            completion_tokens = self.count_tokens(content)
        elif not failed:
            counts = self._prompt_cache.setdefault(
                model,
                {
                    "requests": 0,
                    "prompt_tokens": 0,
                    "cached_prompt_tokens": 0,
                    "cache_write_tokens": 0,
                },
            )
            read, written = prompt_cache_tokens(provider_usage)
            counts["requests"] += 1
            counts["prompt_tokens"] += int(prompt_tokens or 0)
            counts["cached_prompt_tokens"] += read
            counts["cache_write_tokens"] += written
        charged_cost = None if approximate else reported_cost(provider_usage)
        try:
            await self._spending_ledger.record(
                reservation,
                model=model,
                prompt_tokens=int(prompt_tokens or 0),
                completion_tokens=int(completion_tokens or 0),
                approximate_usage=approximate,
                failed=failed,
                reported_cost_usd=charged_cost,
            )
        finally:
            self._openrouter_balance.settle(
                reservation.token,
                self._spending_ledger.cost_of(
                    reservation,
                    prompt_tokens=int(prompt_tokens or 0),
                    completion_tokens=int(completion_tokens or 0),
                    reported_cost_usd=charged_cost,
                ),
            )
        if aac_budget is not None:
            aac_budget.record(
                {
                    "prompt_tokens": int(prompt_tokens or 0),
                    "completion_tokens": int(completion_tokens or 0),
                    "total_tokens": int(prompt_tokens or 0)
                    + int(completion_tokens or 0),
                    "approximate": approximate,
                }
            )

    def _truncation_message(
        self, usage: Any, *, system: str, user: str, additional_prompt_tokens: int = 0
    ) -> str | None:
        """Explain a provider that silently processed only part of the prompt."""

        if isinstance(usage, dict):
            if usage.get("approximate"):
                return None
            reported = usage.get("prompt_tokens")
        else:
            reported = getattr(usage, "prompt_tokens", None)
        # Zero means the provider did not count this call (measured on
        # OpenRouter between normal calls); a cut prompt reports what was read.
        if not isinstance(reported, int) or isinstance(reported, bool) or reported <= 0:
            return None
        estimate = self.count_tokens(f"{system}\n{user}") + max(additional_prompt_tokens, 0)
        # Tokenizers differ by model, so only a large gap means truncation.
        if estimate < 1_024 or reported >= estimate * 0.6:
            return None
        return (
            f"The model processed only {reported} of about {estimate} prompt tokens: "
            "its context window is smaller than the prompt, so part of it was "
            "silently dropped. Use a model with a larger context, or raise the "
            "server's context length (for Ollama, set OLLAMA_CONTEXT_LENGTH)."
        )

    @staticmethod
    def _check_aac_budget(aac_budget: Any) -> None:
        if aac_budget is not None and not aac_budget.allow_call():
            raise LLMBudgetExceededError(
                "The AAC discussion token budget has been reached.",
                details={"scope": "aac"},
            )

    def _trace_exchange(self, model: str, user: str, response: Any) -> None:
        if not self._trace:
            return

        def bounded(value: Any) -> str:
            text = str(value)
            if len(text) <= TRACE_MAX_CHARS:
                return text
            omitted = len(text) - TRACE_MAX_CHARS
            return f"{text[:TRACE_MAX_CHARS]}\n...[{omitted} characters omitted]"

        self._trace.debug(
            f"MODEL: {model}\nUSER:\n{bounded(user)}\nRESPONSE:\n{bounded(response)}"
        )

    async def generate_text(
        self,
        system: SystemPrompt,
        user: str,
        model: Optional[str] = None,
        temperature: float = 1.0,
        reasoning: Optional[str] = None,
        aac_budget: Any = None,
    ) -> str:
        """Generate an unstructured text completion."""
        model = model or self._extraction_model
        if (second := self._route(model)) is not None:
            return await second.generate_text(
                system=system, user=user, model=model, temperature=temperature,
                reasoning=reasoning, aac_budget=aac_budget,
            )
        system_message = self._system_message(system)
        system = system_text(system)

        async with self._client_snapshot() as (raw_client, _):
            for attempt in range(TRANSPORT_RETRIES):
                self._check_aac_budget(aac_budget)
                reservation = await self._reserve_external_attempt(
                    model=model,
                    system=system,
                    user=user,
                )
                recorded = False
                response = None
                content = ""
                try:
                    create_kwargs: Dict[str, Any] = {
                        "model": model,
                        "messages": [
                            system_message,
                            {"role": "user", "content": user},
                        ],
                        **self._request_options(
                            model, temperature=temperature, reasoning=reasoning
                        ),
                    }

                    response = await raw_client.chat.completions.create(**create_kwargs)
                    if not response.choices:
                        raise LLMResponseError(
                            "LLM provider returned no completion choices",
                            details={"model": model},
                        )

                    content = response.choices[0].message.content
                    if not content or not content.strip():
                        raise LLMResponseError(
                            "LLM provider returned an empty completion",
                            details={"model": model},
                        )

                    await self._record_external_attempt(
                        reservation,
                        model=model,
                        system=system,
                        user=user,
                        content=content,
                        provider_usage=getattr(response, "usage", None),
                        failed=False,
                        aac_budget=aac_budget,
                    )
                    recorded = True
                    truncated = self._truncation_message(
                        getattr(response, "usage", None), system=system, user=user
                    )
                    if truncated:
                        raise LLMContextTruncatedError(truncated, details={"model": model})
                    self._trace_exchange(model, user, content)
                    return content
                except (LLMBudgetExceededError, LLMContextTruncatedError):
                    raise
                except LLMResponseError:
                    if not recorded:
                        await self._record_external_attempt(
                            reservation,
                            model=model,
                            system=system,
                            user=user,
                            content=content or "",
                            provider_usage=getattr(response, "usage", None),
                            failed=True,
                            billable=True,
                            aac_budget=aac_budget,
                        )
                        recorded = True
                    raise
                except Exception as exc:
                    if not recorded:
                        await self._record_external_attempt(
                            reservation,
                            model=model,
                            system=system,
                            user=user,
                            content=content or "",
                            provider_usage=getattr(response, "usage", None),
                            failed=True,
                            billable=self._may_be_billed(exc, responded=response is not None),
                            aac_budget=aac_budget,
                        )
                        recorded = True
                    if (refusal := self._credit_refusal(exc)) is not None:
                        raise refusal from exc
                    if attempt < TRANSPORT_RETRIES - 1:
                        logger.warning(
                            f"LLM text call failed: {exc}. Retrying "
                            f"({attempt + 1}/{TRANSPORT_RETRIES})"
                        )
                        await asyncio.sleep(0.5 * (attempt + 1))
                    else:
                        raise LLMProviderError(
                            "LLM text generation failed after retries",
                            details={"model": model, "error": str(exc)},
                        ) from exc
                finally:
                    if not recorded:  # stopped or cancelled mid-request
                        await self._record_external_attempt(
                            reservation,
                            model=model,
                            system=system,
                            user=user,
                            content=content or "",
                            provider_usage=getattr(response, "usage", None),
                            failed=True,
                            billable=True,
                            aac_budget=aac_budget,
                        )

        raise AssertionError("unreachable")

    async def generate_utility(
        self,
        *,
        response_model: type[ResponseT],
        system: SystemPrompt,
        user: str,
        temperature: float = 0.0,
        aac_budget: Any = None,
    ) -> ResponseT:
        """A structured call to the utility model, with thinking off, on the
        server its role runs on."""
        return await self.generate_structured(
            response_model=response_model, system=system, user=user,
            model=self.utility_model, temperature=temperature, reasoning="off",
            aac_budget=aac_budget,
        )

    async def generate_structured(
        self,
        *,
        response_model: type[ResponseT],
        system: SystemPrompt,
        user: str,
        model: Optional[str] = None,
        temperature: float = 1.0,
        reasoning: Optional[str] = None,
        aac_budget: Any = None,
    ) -> ResponseT:
        """Generate and validate a structured completion with Instructor."""
        model = model or self._extraction_model
        if (second := self._route(model)) is not None:
            return await second.generate_structured(
                response_model=response_model, system=system, user=user, model=model,
                temperature=temperature, reasoning=reasoning, aac_budget=aac_budget,
            )
        system_message = self._system_message(system)
        system = system_text(system)
        if self._is_openrouter:
            # The options below depend on what the listing says the model takes.
            await self._load_model_list()
        create_kwargs: Dict[str, Any] = {
            "model": model,
            "messages": [
                system_message,
                {"role": "user", "content": user},
            ],
            "response_model": response_model,
            # Validation retries are controlled below so each provider request
            # receives its own budget reservation and usage record.
            "max_retries": 0,
            **self._request_options(
                model, temperature=temperature, reasoning=reasoning
            ),
        }

        async with self._client_snapshot() as (_, instructor_client):
            response = None
            validation_failures = 0
            transport_failures = 0
            while True:
                self._check_aac_budget(aac_budget)
                reservation = await self._reserve_external_attempt(
                    model=model,
                    system=system,
                    user=user,
                )
                recorded = False
                completion = None
                # Instructor replaces a response's usage with its own running
                # total, which drops the cost the provider billed; keep the
                # provider's own usage for this request.
                provider_usage: list[Any] = []
                hooks = Hooks()
                hooks.on("completion:response", _keep_usage(provider_usage))
                try:
                    (
                        response,
                        completion,
                    ) = await instructor_client.chat.completions.create_with_completion(
                        **create_kwargs, hooks=hooks
                    )
                    await self._record_external_attempt(
                        reservation,
                        model=model,
                        system=system,
                        user=user,
                        content=str(response),
                        provider_usage=_attempt_usage(provider_usage, completion),
                        failed=False,
                        aac_budget=aac_budget,
                    )
                    recorded = True
                    break
                except InstructorRetryException as exc:
                    completion = getattr(exc, "last_completion", None)
                    # Instructor also wraps timeouts and provider errors;
                    # those are transport failures, not invalid output.
                    provider_exc = self._wrapped_provider_error(exc)
                    if not recorded:
                        await self._record_external_attempt(
                            reservation,
                            model=model,
                            system=system,
                            user=user,
                            provider_usage=_attempt_usage(provider_usage, completion),
                            failed=True,
                            billable=(
                                completion is not None
                                if provider_exc is None
                                else self._may_be_billed(provider_exc)
                            ),
                            aac_budget=aac_budget,
                        )
                        recorded = True
                    if provider_exc is not None:
                        if (refusal := self._credit_refusal(provider_exc)) is not None:
                            raise refusal from exc
                        if (
                            self._is_transient_provider_error(provider_exc)
                            and transport_failures < TRANSPORT_RETRIES - 1
                        ):
                            transport_failures += 1
                            logger.warning(
                                "LLM structured provider request failed: {}. Retrying "
                                "({}/{})",
                                type(provider_exc).__name__,
                                transport_failures,
                                TRANSPORT_RETRIES,
                            )
                            await asyncio.sleep(0.5 * transport_failures)
                            continue
                        raise LLMProviderError(
                            "LLM structured provider request failed",
                            details={"model": model, "error": str(provider_exc)},
                            transient=self._is_transient_provider_error(provider_exc),
                        ) from exc
                    refusal_reason = self._refusal_reason(completion)
                    if refusal_reason is not None:
                        details = self._structured_validation_error_details(model, exc)
                        details["refusal_reason"] = refusal_reason
                        details["finish_reason"] = self._completion_finish_reason(completion) or "none"
                        logger.warning(
                            "LLM structured request declined model={} reason={} "
                            "finish_reason={} validation_error={}",
                            model, refusal_reason, details["finish_reason"],
                            details.get("validation_error_type"),
                        )
                        raise LLMRefusalError(
                            "LLM declined the structured request",
                            details=details,
                        ) from exc
                    if validation_failures < VALIDATION_RETRIES:
                        validation_failures += 1
                        logger.warning(
                            "LLM structured response failed validation; retrying "
                            "({}/{})",
                            validation_failures,
                            VALIDATION_RETRIES,
                        )
                        continue
                    raise LLMResponseError(
                        "LLM structured response failed validation",
                        details=self._structured_validation_error_details(model, exc),
                    ) from exc
                except (
                    APIConnectionError,
                    APIStatusError,
                    APITimeoutError,
                    RateLimitError,
                ) as exc:
                    if not recorded:
                        await self._record_external_attempt(
                            reservation,
                            model=model,
                            system=system,
                            user=user,
                            provider_usage=_attempt_usage(provider_usage, completion),
                            failed=True,
                            billable=self._may_be_billed(exc),
                            aac_budget=aac_budget,
                        )
                        recorded = True
                    if (refusal := self._credit_refusal(exc)) is not None:
                        raise refusal from exc
                    if (
                        self._is_transient_provider_error(exc)
                        and transport_failures < TRANSPORT_RETRIES - 1
                    ):
                        transport_failures += 1
                        logger.warning(
                            "LLM structured provider request failed: {}. Retrying "
                            "({}/{})",
                            type(exc).__name__,
                            transport_failures,
                            TRANSPORT_RETRIES,
                        )
                        await asyncio.sleep(0.5 * transport_failures)
                        continue
                    raise LLMProviderError(
                        "LLM structured provider request failed",
                        details={"model": model, "error": str(exc)},
                        transient=self._is_transient_provider_error(exc),
                    ) from exc
                except Exception as exc:
                    raw_response = getattr(exc, "raw_response", None)
                    if not recorded:
                        await self._record_external_attempt(
                            reservation,
                            model=model,
                            system=system,
                            user=user,
                            provider_usage=_attempt_usage(provider_usage, completion),
                            failed=True,
                            billable=self._may_be_billed(
                                exc,
                                responded=completion is not None or raw_response is not None,
                            ),
                            aac_budget=aac_budget,
                        )
                        recorded = True
                    refusal_reason = self._refusal_reason(raw_response)
                    error = LLMRefusalError if refusal_reason else LLMResponseError
                    details = {"model": model, "error": str(exc)}
                    if refusal_reason:
                        details["refusal_reason"] = refusal_reason
                        details["finish_reason"] = self._completion_finish_reason(raw_response) or "none"
                        logger.warning(
                            "LLM structured request declined model={} reason={} finish_reason={}",
                            model, refusal_reason, details["finish_reason"],
                        )
                    raise error(
                        "LLM structured generation failed",
                        details=details,
                    ) from exc
                finally:
                    if not recorded:  # stopped or cancelled mid-request
                        await self._record_external_attempt(
                            reservation,
                            model=model,
                            system=system,
                            user=user,
                            provider_usage=_attempt_usage(provider_usage, completion),
                            failed=True,
                            billable=True,
                            aac_budget=aac_budget,
                        )

        if response is None:
            raise AssertionError("structured generation completed without a response")
        truncated = self._truncation_message(
            _attempt_usage(provider_usage, completion), system=system, user=user
        )
        if truncated:
            raise LLMContextTruncatedError(truncated, details={"model": model})
        self._trace_exchange(model, user, response)
        return response

    @staticmethod
    def _wrapped_provider_error(exc: InstructorRetryException) -> Exception | None:
        attempts = getattr(exc, "failed_attempts", None) or ()
        candidates = [attempt.exception for attempt in attempts[-1:]]
        candidates.append(exc.__cause__)
        for candidate in candidates:
            if isinstance(candidate, (APIConnectionError, APIStatusError)):
                return candidate
        return None

    @staticmethod
    def _is_refusal(completion: Any) -> bool:
        """A provider content block, or a model that declined instead of answering."""

        return LLMService._refusal_reason(completion) is not None

    @staticmethod
    def _completion_finish_reason(completion: Any) -> str | None:
        choices = getattr(completion, "choices", None) or ()
        return getattr(choices[0], "finish_reason", None) if choices else None

    @staticmethod
    def _refusal_reason(completion: Any) -> str | None:
        """Return a safe category without retaining response text in logs."""

        error = getattr(completion, "error", None)
        if isinstance(error, dict):
            metadata = error.get("metadata") or {}
            return (
                "provider_content_policy"
                if metadata.get("error_type") == "content_policy_violation"
                else None
            )
        choices = getattr(completion, "choices", None) or ()
        if not choices:
            return None
        if getattr(choices[0], "finish_reason", None) == "content_filter":
            return "content_filter"
        message = getattr(choices[0], "message", None)
        if getattr(message, "refusal", None):
            return "message_refusal"
        if _REFUSAL_TEXT.match(getattr(message, "content", None) or ""):
            return "refusal_text"
        return None

    @staticmethod
    def _is_transient_provider_error(exc: Exception) -> bool:
        """Retry dropped connections, timeouts, rate limits, and provider 5xx."""

        if isinstance(exc, (APIConnectionError, RateLimitError)):
            return True
        return isinstance(exc, APIStatusError) and exc.status_code >= 500

    @staticmethod
    def _structured_validation_error_details(
        model: str, exc: InstructorRetryException
    ) -> Dict[str, str]:
        """Preserve bounded model-output diagnostics for retry handling."""

        details = {"model": model, "error": str(exc)}
        attempts = getattr(exc, "failed_attempts", None) or ()
        if attempts:
            validation_error = getattr(attempts[-1], "exception", None)
            if validation_error is not None:
                details["validation_error_type"] = type(validation_error).__name__
        last_completion = getattr(exc, "last_completion", None)
        if last_completion is not None:
            excerpt = str(last_completion)
            if excerpt:
                details["response_excerpt"] = excerpt[:4096]
        return details

    async def stream_with_tools(
        self,
        system: SystemPrompt,
        user: str,
        tools: List[Dict],
        model: Optional[str] = None,
        temperature: float = 0.0,
        reasoning: Optional[str] = "low",
        aac_budget: Any = None,
        max_completion_tokens: int | None = None,
    ) -> AsyncIterator[InternalAgentStreamEvent]:
        """Streaming completion with tools. Defaults to agent model."""
        model = model or self._agent_model
        if (second := self._route(model)) is not None:
            async with aclosing(second.stream_with_tools(
                system=system, user=user, tools=tools, model=model,
                temperature=temperature, reasoning=reasoning, aac_budget=aac_budget,
                max_completion_tokens=max_completion_tokens,
            )) as routed:
                async for event in routed:
                    yield event
            return
        is_openrouter = self._is_openrouter
        async with self._client_snapshot() as (raw_client, _):
            # Closing this generator must close the inner one right away, so
            # its cleanup (closing the provider stream, recording spend) does
            # not wait for the event loop's generator finalizer.
            async with aclosing(self._stream_with_client(
                raw_client=raw_client,
                system=system_text(system),
                system_message=self._system_message(system),
                user=user,
                tools=tools,
                model=model,
                temperature=temperature,
                reasoning=reasoning,
                is_openrouter=is_openrouter,
                aac_budget=aac_budget,
                max_completion_tokens=max_completion_tokens,
            )) as events:
                async for event in events:
                    yield event

    async def _stream_with_client(
        self,
        *,
        raw_client: AsyncOpenAI,
        system: str,
        system_message: Dict[str, Any],
        user: str,
        tools: List[Dict],
        model: str,
        temperature: float,
        reasoning: Optional[str],
        is_openrouter: bool,
        aac_budget: Any = None,
        max_completion_tokens: int | None = None,
    ) -> AsyncIterator[InternalAgentStreamEvent]:
        tool_schema_tokens = self.count_tokens(
            json.dumps(tools, sort_keys=True, default=str, separators=(",", ":"))
        )
        for attempt in range(TRANSPORT_RETRIES):
            content = ""
            tool_calls_by_index: Dict[int, StreamToolCall] = {}
            tool_calls_detected = False
            emitted_output = False
            usage: Optional[StreamUsage] = None
            finish_reason: Optional[str] = None
            try:
                self._check_aac_budget(aac_budget)
                reservation = await self._reserve_external_attempt(
                    model=model,
                    system=system,
                    user=user,
                    additional_prompt_tokens=tool_schema_tokens,
                )
            except LLMBudgetExceededError as exc:
                # The code ends the run; without it the executor retried the
                # step until it gave up with a generic failure.
                yield {
                    "event": "step_error",
                    "data": {
                        "kind": "provider",
                        "message": str(exc),
                        "code": "llm_budget_exhausted",
                        "retryable": False,
                    },
                }
                return
            except ConfigurationError as exc:
                # No API key, or a spending cap with no price for this model:
                # retrying the step cannot fix either, so the run must end.
                yield {
                    "event": "step_error",
                    "data": {
                        "kind": "provider",
                        "message": str(exc),
                        "code": "model_not_configured",
                        "retryable": False,
                    },
                }
                return
            recorded = False
            response = None

            try:
                create_kwargs: Dict[str, Any] = dict(
                    model=model,
                    messages=[
                        system_message,
                        {"role": "user", "content": user},
                    ],
                    tools=tools,
                    tool_choice="auto",
                    stream=True,
                    **self._request_options(
                        model,
                        temperature=temperature,
                        reasoning=reasoning,
                        max_completion_tokens=max_completion_tokens,
                    ),
                )
                # Standard OpenAI option, also honored by Ollama, vLLM, and
                # LM Studio; usage is needed for accounting and truncation checks.
                create_kwargs["stream_options"] = {"include_usage": True}

                response = await raw_client.chat.completions.create(**create_kwargs)

                async for chunk in response:
                    if getattr(chunk, "usage", None):
                        usage = {
                            "prompt_tokens": chunk.usage.prompt_tokens,
                            "completion_tokens": chunk.usage.completion_tokens,
                            "total_tokens": chunk.usage.total_tokens,
                            "cached_prompt_tokens": prompt_cache_tokens(chunk.usage)[0],
                            "cache_write_tokens": prompt_cache_tokens(chunk.usage)[1],
                            "cost_usd": reported_cost(chunk.usage),
                            "approximate": False,
                        }
                    if not chunk.choices:
                        continue

                    delta = chunk.choices[0].delta
                    finish_reason = getattr(chunk.choices[0], "finish_reason", None) or finish_reason

                    if delta.content:
                        content += delta.content
                        if not tool_calls_detected:
                            emitted_output = True
                            yield {
                                "event": "token",
                                "data": {"content": delta.content},
                            }

                    if delta.tool_calls:
                        tool_calls_detected = True
                        for tc in delta.tool_calls:
                            idx = tc.index
                            if idx not in tool_calls_by_index:
                                tool_calls_by_index[idx] = {"name": "", "arguments": ""}
                            if getattr(tc, "id", None):
                                tool_calls_by_index[idx]["id"] = tc.id
                            if tc.function.name:
                                tool_calls_by_index[idx]["name"] = tc.function.name
                            if tc.function.arguments:
                                tool_calls_by_index[idx]["arguments"] += (
                                    tc.function.arguments
                                )

                    if hasattr(delta, "reasoning_details") and delta.reasoning_details:
                        for rd in delta.reasoning_details:
                            if hasattr(rd, "content") and rd.content:
                                emitted_output = True
                                yield {
                                    "event": "thinking",
                                    "data": {"content": rd.content},
                                }

                if not usage:
                    p_tokens = self.count_tokens(f"{system}\n{user}")
                    c_tokens = self.count_tokens(content)
                    usage = {
                        "prompt_tokens": p_tokens,
                        "completion_tokens": c_tokens,
                        "total_tokens": p_tokens + c_tokens,
                        "approximate": True,
                    }

                await self._record_external_attempt(
                    reservation,
                    model=model,
                    system=system,
                    user=user,
                    content=content,
                    provider_usage=usage,
                    failed=False,
                    additional_prompt_tokens=tool_schema_tokens,
                    aac_budget=aac_budget,
                )
                recorded = True
                truncated = self._truncation_message(
                    usage, system=system, user=user,
                    additional_prompt_tokens=tool_schema_tokens,
                )
                if truncated:
                    yield {
                        "event": "step_error",
                        "data": {
                            "kind": "provider",
                            "message": truncated,
                            "code": "provider_context_limit",
                            "retryable": False,
                        },
                    }
                    return

                if tool_calls_by_index:
                    calls = [
                        tool_calls_by_index[i]
                        for i in sorted(tool_calls_by_index.keys())
                    ]
                    invalid_indexes = [
                        index
                        for index, call in enumerate(calls)
                        if not call["name"].strip()
                    ]
                    if invalid_indexes:
                        yield {
                            "event": "step_error",
                            "data": {
                                "kind": "provider",
                                "message": (
                                    "LLM returned incomplete tool calls at indexes "
                                    f"{invalid_indexes}"
                                ),
                            },
                        }
                        return
                    for call in calls:
                        if not call["arguments"].strip():
                            call["arguments"] = "{}"

                    yield {
                        "event": "tool_calls",
                        "data": {
                            "content": content,
                            "calls": calls,
                        },
                    }

                yield {
                    "event": "step_completed",
                    "data": {
                        "content": content,
                        "usage": usage,
                        "finish_reason": finish_reason,
                    },
                }
                return

            except Exception as exc:
                if not recorded:
                    await self._record_external_attempt(
                        reservation,
                        model=model,
                        system=system,
                        user=user,
                        content=content,
                        provider_usage=usage,
                        failed=True,
                        billable=self._may_be_billed(
                            exc, responded=bool(emitted_output or tool_calls_detected),
                        ),
                        additional_prompt_tokens=tool_schema_tokens,
                        aac_budget=aac_budget,
                    )
                    recorded = True
                if (refusal := self._credit_refusal(exc)) is not None:
                    yield {
                        "event": "step_error",
                        "data": {
                            "kind": "provider",
                            "message": str(refusal),
                            "code": "llm_budget_exhausted",
                            "retryable": False,
                        },
                    }
                    return
                if isinstance(exc, APIStatusError) and exc.status_code in {400, 413, 422}:
                    detail = str(getattr(exc, "body", "") or exc).lower()
                    if any(marker in detail for marker in (
                        "context_length", "context length", "context window",
                        "maximum context", "too many tokens", "token limit",
                    )):
                        yield {
                            "event": "step_error",
                            "data": {
                                "kind": "provider",
                                "message": "Configured prompt and response reserve exceed this model's context limit.",
                                "code": "provider_context_limit",
                                "retryable": False,
                            },
                        }
                        return
                if attempt < TRANSPORT_RETRIES - 1:
                    if emitted_output or tool_calls_detected:
                        logger.error(
                            f"Stream failed ({model}) mid-generation: {exc}. "
                            "Cannot retry safely."
                        )
                        yield {
                            "event": "step_error",
                            "data": {
                                "kind": "provider",
                                "message": (
                                    f"Stream interrupted mid-generation: {str(exc)}"
                                ),
                            },
                        }
                        return
                    logger.warning(
                        f"Stream failed ({model}): {exc}. Retrying in "
                        f"{0.5 * (attempt + 1)}s..."
                    )
                    await asyncio.sleep(0.5 * (attempt + 1))
                    continue
                logger.error(
                    f"Stream failed ({model}) after {TRANSPORT_RETRIES} retries: {exc}"
                )
                yield {
                    "event": "step_error",
                    "data": {"kind": "provider", "message": str(exc)},
                }
                return
            finally:
                if response is not None:
                    # A stopped run or a failure leaves the provider stream
                    # open; close it so the connection (and possibly the
                    # generation) does not run on until garbage collection.
                    close = getattr(response, "close", None) or getattr(
                        response, "aclose", None
                    )
                    try:
                        if close is not None:
                            await close()
                    except Exception as close_error:
                        logger.debug(f"Closing the LLM stream failed: {close_error}")
                if not recorded:  # the stream was closed or cancelled
                    await self._record_external_attempt(
                        reservation,
                        model=model,
                        system=system,
                        user=user,
                        content=content,
                        provider_usage=usage,
                        failed=True,
                        billable=True,
                        additional_prompt_tokens=tool_schema_tokens,
                        aac_budget=aac_budget,
                    )

    async def close(self):
        async with self._close_lock:
            second, self._second = self._second, None
            await self._close_owned_clients()
            if second is not None:
                await second.close()
            if self._second_retirements:
                await asyncio.gather(*tuple(self._second_retirements), return_exceptions=True)

    async def _close_owned_clients(self):
        self._closed = True
        active_client = self._raw_client
        if active_client is not None:
            self._retired_clients.add(active_client)
        self._raw_client = None
        self._client = None
        self._api_key = ""

        current_task = asyncio.current_task()
        active_requests = [
            task
            for task in self._active_requests
            if task is not current_task and not task.done()
        ]
        if active_requests:
            _, pending = await asyncio.wait(
                active_requests,
                timeout=CLIENT_SHUTDOWN_TIMEOUT,
            )
            if pending:
                logger.warning(
                    f"Closing LLM clients with {len(pending)} requests still active"
                )

        if self._retirement_tasks:
            await asyncio.gather(
                *tuple(self._retirement_tasks.values()),
                return_exceptions=True,
            )

        clients = set(self._retired_clients)
        if active_client is not None:
            clients.add(active_client)
        failures = []
        for client in clients:
            try:
                await client.close()
            except Exception as exc:
                failures.append(exc)
            else:
                self._retired_clients.discard(client)
        if failures:
            raise RuntimeError("LLM client cleanup failed") from failures[0]
