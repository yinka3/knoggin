"""Credential-free settings and apply-status responses."""

from pydantic import BaseModel, ConfigDict

from common.api_keys import (
    brave_api_key,
    jev_api_key,
    llm_api_key,
    llm_api_key_variable,
    second_server_api_key,
    tavily_api_key,
)
from common.schema.jev import JevPolicy
from common.schema.settings import (
    DeveloperSettings,
    LLMSpendingBudgetSettings,
    RootConfig,
)
from common.utils.time_utils import machine_zone, zone_name
from infrastructure.llm_client import (
    base_url_override,
    effective_base_url,
    local_thinking_warning,
)


class APIModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class LLMSettingsView(APIModel):
    agent_model: str
    extraction_model: str
    merge_model: str
    # None means the extraction model does the utility model's jobs.
    utility_model: str | None
    # The second model server, and where each role runs: "base" or "second".
    second_server_url: str | None
    agent_server: str
    extraction_server: str
    merge_server: str
    utility_server: str
    base_url: str | None
    # KNOGGIN_LLM_BASE_URL, which the server uses instead of base_url when set.
    base_url_override: str | None
    request_timeout_seconds: float
    thinking: str
    # Set when the chosen thinking mode makes a local model much slower.
    thinking_warning: str | None
    spending_budget: LLMSpendingBudgetSettings
    # Whether the key the current server uses is set, and which variable that
    # is: OPENROUTER_API_KEY for OpenRouter, else LLM_SERVER_API_KEY.
    api_key_configured: bool
    api_key_variable: str
    # Whether SECOND_SERVER_API_KEY is set, for the second server.
    second_server_api_key_configured: bool


class SearchSettingsView(APIModel):
    provider: str
    brave_api_key_configured: bool
    tavily_api_key_configured: bool


class JevSettingsView(JevPolicy):
    endpoint: str
    shutdown_timeout_seconds: float
    api_key_configured: bool


class SettingsView(APIModel):
    user_aliases: list[str]
    # The saved IANA zone, and the zone in use: unset falls back to the machine's.
    timezone: str | None
    effective_timezone: str
    llm: LLMSettingsView
    search: SearchSettingsView
    jev: JevSettingsView
    developer_settings: DeveloperSettings

    @classmethod
    def from_config(cls, config: RootConfig) -> "SettingsView":
        return cls(
            user_aliases=config.user_aliases,
            timezone=config.timezone,
            effective_timezone=config.timezone or zone_name(machine_zone()),
            llm=LLMSettingsView(
                agent_model=config.llm.agent_model,
                extraction_model=config.llm.extraction_model,
                merge_model=config.llm.merge_model,
                utility_model=config.llm.utility_model,
                second_server_url=config.llm.second_server_url,
                agent_server=config.llm.agent_server,
                extraction_server=config.llm.extraction_server,
                merge_server=config.llm.merge_server,
                utility_server=config.llm.utility_server,
                base_url=config.llm.base_url,
                base_url_override=base_url_override(),
                request_timeout_seconds=config.llm.request_timeout_seconds,
                thinking=config.llm.thinking,
                thinking_warning=local_thinking_warning(
                    effective_base_url(config.llm.base_url), config.llm.thinking
                ) or (
                    local_thinking_warning(config.llm.second_server_url, config.llm.thinking)
                    if config.llm.second_server_url else None
                ),
                spending_budget=config.llm.spending_budget,
                api_key_configured=bool(
                    llm_api_key(effective_base_url(config.llm.base_url))
                ),
                api_key_variable=llm_api_key_variable(
                    effective_base_url(config.llm.base_url)
                ),
                second_server_api_key_configured=bool(second_server_api_key()),
            ),
            search=SearchSettingsView(
                provider=config.search.provider,
                brave_api_key_configured=bool(brave_api_key()),
                tavily_api_key_configured=bool(tavily_api_key()),
            ),
            jev=JevSettingsView(
                **config.jev.model_dump(),
                api_key_configured=bool(jev_api_key()),
            ),
            developer_settings=config.developer_settings,
        )


class SettingsStatus(APIModel):
    generation: int
    persisted: bool
    activated: bool
    failed_subscriptions: tuple[int, ...]
    pending_subscriptions: tuple[int, ...]
    restart_required_fields: tuple[str, ...]
    fully_applied: bool


def settings_status(runtime) -> SettingsStatus:
    status = runtime.config_manager.last_apply_status
    current = runtime.config_manager.config
    startup = runtime.startup_config
    restart_fields: tuple[str, ...] = ()
    if startup is not None:
        compared = (
            ("user_aliases", startup.user_aliases, current.user_aliases),
            (
                "developer_settings.documents.project_library_root",
                startup.developer_settings.documents.project_library_root,
                current.developer_settings.documents.project_library_root,
            ),
            (
                "developer_settings.documents.rerank_enabled",
                startup.developer_settings.documents.rerank_enabled,
                current.developer_settings.documents.rerank_enabled,
            ),
            (
                "developer_settings.documents.rerank_candidates",
                startup.developer_settings.documents.rerank_candidates,
                current.developer_settings.documents.rerank_candidates,
            ),
            (
                "developer_settings.jobs.document_indexing.reconciliation_interval_seconds",
                startup.developer_settings.jobs.document_indexing.reconciliation_interval_seconds,
                current.developer_settings.jobs.document_indexing.reconciliation_interval_seconds,
            ),
            (
                "developer_settings.search",
                startup.developer_settings.search,
                current.developer_settings.search,
            ),
        )
        restart_fields = tuple(
            path for path, before, after in compared if before != after
        )
    return SettingsStatus(
        generation=status.generation,
        persisted=status.persisted,
        activated=status.activated,
        failed_subscriptions=status.failed_subscriptions,
        pending_subscriptions=status.pending_subscriptions,
        restart_required_fields=restart_fields,
        fully_applied=status.fully_applied and not restart_fields,
    )
