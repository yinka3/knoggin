from typing import Dict, List, Literal, Optional
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, field_validator, model_validator

from common.api_keys import is_openrouter_url
from common.schema.agent.settings import AgentLimitSettings, PromptMemorySettings
from common.schema.config import ConfigModel
from common.schema.jev import JevSettings

DEFAULT_SPARSE_CONTEXT_VERBS = [
    "accepted",
    "acknowledged",
    "added",
    "agreed",
    "answered",
    "approved",
    "asked",
    "called",
    "checked",
    "confirmed",
    "did",
    "emailed",
    "forwarded",
    "liked",
    "mentioned",
    "messaged",
    "noted",
    "okayed",
    "pinged",
    "reacted",
    "replied",
    "responded",
    "said",
    "sent",
    "shared",
    "signed",
    "submitted",
    "texted",
    "told",
    "updated",
    "wrote",
    "yes",
]


class SemanticWindowRetrySettings(ConfigModel):
    """Bounded retry policy for durable project semantic windows."""

    max_attempts: int = Field(3, ge=1, le=20)
    initial_backoff_seconds: int = Field(30, ge=1, le=3_600)
    max_backoff_seconds: int = Field(300, ge=1, le=86_400)

    @model_validator(mode="after")
    def validate_backoff_range(self):
        if self.max_backoff_seconds < self.initial_backoff_seconds:
            raise ValueError("max_backoff_seconds must be >= initial_backoff_seconds")
        return self


class ContextSettings(ConfigModel):
    """Project Context size and what each update reads."""

    # Optional model overrides; otherwise both use the extraction model. The
    # update runs once per window and decides what changed, including which
    # user-stated rules a change triggers.
    update_model: str | None = None
    maintenance_model: str | None = None
    # After each update, a block it added to a section that already has
    # blocks is checked against them: when it is a newer state of one, the
    # add becomes a replace, so the old fact does not stay beside the new.
    # One small call per window that adds such a block; check_model defaults
    # to the extraction model, and check_candidates caps the blocks shown.
    check_additions: bool = True
    check_model: str | None = None
    check_candidates: int = Field(12, ge=1, le=100)
    # The size Context is kept under. The update is told how full it is.
    max_tokens: int = Field(40_000, ge=1_000, le=1_000_000)
    # Episodes from earlier windows the update reads as background.
    earlier_episodes: int = Field(12, ge=0, le=100)
    # The maintainer merges, compresses, and (over budget) drops blocks after
    # this many Episodes from Context-changing windows, or when Context is
    # over max_tokens.
    maintain_every_episodes: int = Field(12, ge=1, le=1_000)
    # The most blocks one maintainer run may remove, as a share of Context.
    maintain_max_removed_share: float = Field(0.3, gt=0, le=1)


class ForgetSettings(ConfigModel):
    erase_after_days: int = Field(3, ge=0)
    erase_interval_seconds: int = Field(86_400, ge=1)


class IngestionSettings(ConfigModel):
    message_edit_window_seconds: int = Field(600, ge=1, le=86_400)
    # The admission-size ceiling for project-level semantic windows. A smaller
    # extraction model lowers it to window_share_of_model_context of that
    # model's context, because the Context stage sends the whole window, the
    # current Context, and its instructions in one call.
    semantic_window_tokens: int = Field(128_000, ge=1, le=1_000_000)
    window_share_of_model_context: float = Field(0.4, gt=0, le=1)
    # A window smaller than the ceiling closes after this long with no new
    # finished exchange.
    idle_flush_seconds: int = Field(300, ge=1, le=86_400)
    # Recorded exchanges one import request may carry.
    max_import_exchanges: int = Field(1_000, ge=1, le=100_000)
    semantic_window_retry: SemanticWindowRetrySettings = Field(
        default_factory=SemanticWindowRetrySettings
    )
    context: ContextSettings = Field(default_factory=ContextSettings)
    forget: ForgetSettings = Field(default_factory=ForgetSettings)


class DocumentIndexingSettings(ConfigModel):
    reconciliation_interval_seconds: int = Field(60, ge=10)


class DocumentSettings(ConfigModel):
    project_library_root: str = Field("data/projects", min_length=1)
    rerank_enabled: bool = True
    rerank_candidates: int = Field(15, ge=1, le=50)
    max_workspaces_per_project: int = Field(3, ge=1, le=20)
    max_document_upload_bytes: int = Field(50 * 1024 * 1024, ge=1, le=512 * 1024 * 1024)
    # Most files one project's scan will track; a scan past it fails.
    max_reconciled_files: int = Field(10_000, ge=100, le=1_000_000)
    max_staged_folder_bytes: int = Field(2 * 1024 * 1024 * 1024, ge=1)
    max_active_folder_intakes: int = Field(2, ge=1)
    folder_intake_idle_seconds: int = Field(2 * 60 * 60, ge=1)
    max_source_batch_items: int = Field(20, ge=1, le=1_000)


class EpisodeSettings(ConfigModel):
    """Configuration for bounded episodic-memory generation windows."""

    enabled: bool = Field(True)
    # Generation batches and the maximum source evidence an Episode may own
    # are intentionally separate controls.
    max_episode_source_messages: int = Field(72, ge=1, le=10_000)
    max_episode_source_tokens: int = Field(12_000, ge=1, le=1_000_000)
    # A server-owned hard cap across every persisted narrative field.  The
    # prompt uses 90% of this value; persistence validates the full limit.
    max_narrative_chars: int = Field(4000, ge=500, le=20000)


class ConflictDiscoverySettings(ConfigModel):
    """Bounded relationship-conflict discovery and review settings."""

    enabled: bool = Field(True)
    mode: Literal["manual", "assisted"] = Field("assisted")
    interval_hours: int = Field(48, ge=1)
    max_seed_span_days: int = Field(60, ge=1, le=365)
    max_package_tokens: int = Field(50_000, ge=1_000, le=200_000)


class DuplicateReviewSettings(ConfigModel):
    # In the background, the merge model checks likely duplicate entities and
    # opens a merge review for each it confirms; the user approves each one.
    # One model call per pair, and an unchanged pair is not checked again.
    enabled: bool = True
    interval_hours: int = Field(5, ge=1)
    max_pairs_per_run: int = Field(10, ge=1, le=100)


class JobSettings(ConfigModel):
    document_indexing: DocumentIndexingSettings = Field(
        default_factory=DocumentIndexingSettings
    )
    episode: EpisodeSettings = Field(default_factory=EpisodeSettings)
    conflict_discovery: ConflictDiscoverySettings = Field(
        default_factory=ConflictDiscoverySettings
    )
    duplicate_review: DuplicateReviewSettings = Field(
        default_factory=DuplicateReviewSettings
    )


class ExtractionSettings(ConfigModel):
    """Entity and relationship extraction, one Episode's messages per call."""

    # Earlier Episode summaries each call reads as background; 0 turns it off.
    vp01_episode_lookback: int = Field(1, ge=0, le=20)
    vp02_episode_lookback: int = Field(2, ge=0, le=20)
    # Episode calls one window runs at once.
    max_parallel_episodes: int = Field(8, ge=1, le=64)


class SearchSettings(ConfigModel):
    fts_limit: int = Field(50, ge=1)
    semantic_message_limit: int = Field(50, ge=1)
    semantic_message_threshold: float = Field(0.25, ge=0.0, le=1.0)
    rerank_candidates: int = Field(25, ge=1)
    default_message_limit: int = Field(8, ge=1)
    default_entity_limit: int = Field(5, ge=1)
    default_activity_hours: int = Field(24, ge=1)
    # Below this an Episode is only vaguely related, and it crowds out real hits.
    episode_similarity_threshold: float = Field(0.5, ge=0.0, le=1.0)
    # Episodes one search_episodes or read_recent_episodes page returns.
    episode_page_size: int = Field(10, ge=1, le=50)
    # Each search channel fetches this many pages of candidates before ranking.
    episode_candidate_pages: int = Field(3, ge=1, le=10)
    # Rank fusion damping: higher lets lower-ranked matches count for more.
    episode_rank_fusion_k: int = Field(60, ge=1, le=1000)
    # The query plus rewordings one Episode search may run.
    episode_max_queries: int = Field(4, ge=1, le=10)
    # Events one list_events page returns; each is one short line.
    event_page_size: int = Field(25, ge=1, le=100)


class EntityResolutionSettings(ConfigModel):
    candidate_fuzzy_threshold: int = Field(85, ge=50, le=100)
    resolution_threshold: float = Field(0.85, ge=0.0, le=1.0)
    resolution_margin: float = Field(0.10, ge=0.0, le=1.0)
    common_word_frequency_threshold: float = Field(1e-5, ge=0.0, allow_inf_nan=False)
    sparse_context_verbs: List[str] = Field(
        default_factory=lambda: list(DEFAULT_SPARSE_CONTEXT_VERBS)
    )


class LLMModelPricing(ConfigModel):
    """Provider pricing for one model, in USD per million tokens. Overrides
    the price OpenRouter lists for the model."""

    input_usd_per_million_tokens: float = Field(ge=0.0, allow_inf_nan=False)
    output_usd_per_million_tokens: float = Field(ge=0.0, allow_inf_nan=False)


class LLMSpendingBudgetSettings(ConfigModel):
    """One server-wide external-model spending ceiling, not per subsystem."""

    limit_usd: Optional[float] = Field(None, ge=0.0, allow_inf_nan=False)
    model_pricing: Dict[str, LLMModelPricing] = Field(default_factory=dict)
    fallback_pricing: Optional[LLMModelPricing] = None
    reservation_output_tokens: int = Field(1_024, ge=0, le=32_768)
    reset_key: str = Field("")


class LLMSettings(ConfigModel):
    # The API key is read from OPENROUTER_API_KEY (common.api_keys), never saved.
    base_url: Optional[str] = None
    agent_model: str = Field("google/gemini-3-flash-preview")
    extraction_model: str = Field("anthropic/claude-haiku-5.5")
    merge_model: str = Field("anthropic/claude-haiku-5.5")
    # Short jobs that sit between the agent's answer and the user, such as
    # naming the sources a plain-text answer used. Its calls never think, even
    # with thinking: provider_default. Empty uses extraction_model.
    utility_model: Optional[str] = None
    # A second model server, for roles that should not run at base_url: say,
    # memory building on your own GPU while the agent stays on OpenRouter. Any
    # OpenAI-compatible server but OpenRouter, which goes in base_url. Its key,
    # if it needs one, is SECOND_SERVER_API_KEY. KNOGGIN_LLM_BASE_URL does not
    # change it.
    second_server_url: Optional[str] = None
    # Where each role runs: "base" (base_url) or "second" (second_server_url).
    # A call goes to the second server when its model is one a role there
    # names, so a Context or Brain model override follows that role's model.
    agent_server: Literal["base", "second"] = "base"
    extraction_server: Literal["base", "second"] = "base"
    merge_server: Literal["base", "second"] = "base"
    utility_server: Literal["base", "second"] = "base"
    # Long windows and local models can take minutes for one completion.
    request_timeout_seconds: float = Field(300.0, gt=0, le=3_600, allow_inf_nan=False)
    # Thinking control. With planning_only (fast default), agent steps think:
    # on local servers (Ollama, vLLM), which can only switch it on or off, just
    # the planning and final answer steps; on OpenRouter, every agent step
    # within the token budgets below. Every other call, such as memory
    # building, is asked not to think. off turns thinking off for every call.
    # provider_default leaves those other calls to the server's default, which
    # for most reasoning models is to think, and is much slower. An OpenRouter
    # model whose thinking cannot be turned off runs at its lowest effort.
    thinking: Literal["provider_default", "planning_only", "off"] = "planning_only"
    # OpenRouter thinking-token caps for agent steps. Planning, replanning and
    # the final answer use planning_thinking_tokens; tool steps use
    # step_thinking_tokens. Each is cut to fit the agent's reply cap
    # (prompt_memory response_reserve_tokens) with room for the answer, and a
    # value under 1024 turns thinking off for those steps.
    planning_thinking_tokens: int = Field(4_096, ge=0)
    step_thinking_tokens: int = Field(1_024, ge=0)
    spending_budget: LLMSpendingBudgetSettings = Field(
        default_factory=LLMSpendingBudgetSettings
    )

    @field_validator("utility_model", "second_server_url")
    @classmethod
    def _blank_is_unset(cls, value: Optional[str]) -> Optional[str]:
        # "" clears utility_model back to the extraction model, and
        # second_server_url to no second server.
        return (value or "").strip() or None

    @field_validator("second_server_url")
    @classmethod
    def _second_server_is_another_server(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        parsed = urlsplit(value)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("second_server_url must be an http:// or https:// URL")
        if is_openrouter_url(value):
            raise ValueError(
                "second_server_url can't be OpenRouter; put OpenRouter in base_url "
                "and the other server here"
            )
        return value.rstrip("/")

    @model_validator(mode="after")
    def _each_model_has_one_server(self):
        roles = self.role_models()
        servers = {role: getattr(self, f"{role}_server") for role in roles}
        on_second = [role for role, server in servers.items() if server == "second"]
        if on_second and not self.second_server_url:
            raise ValueError(
                f"{', '.join(f'{role}_server' for role in on_second)} is second, "
                "but second_server_url is not set"
            )
        # Calls find their server by model name, so a name can't be on both.
        for name in set(roles.values()):
            sharing = [role for role, model in roles.items() if model == name]
            if len({servers[role] for role in sharing}) > 1:
                hint = (
                    "; set utility_model, which otherwise is the extraction model"
                    if "utility" in sharing and not self.utility_model else ""
                )
                raise ValueError(
                    f"{name} is the model for {', '.join(sharing)}, which run on "
                    f"different servers; give each server its own model{hint}"
                )
        return self

    def role_models(self) -> Dict[str, str]:
        """Each role's model, the utility model's empty one filled in."""

        return {
            "agent": self.agent_model,
            "extraction": self.extraction_model,
            "merge": self.merge_model,
            "utility": self.utility_model or self.extraction_model,
        }

    def second_server_models(self) -> frozenset[str]:
        """The models whose calls go to the second server."""

        if not self.second_server_url:
            return frozenset()
        return frozenset(
            model for role, model in self.role_models().items()
            if getattr(self, f"{role}_server") == "second"
        )


class SearchAPIKeySettings(ConfigModel):
    # Brave and Tavily keys come from BRAVE_API_KEY / TAVILY_API_KEY.
    provider: str = Field("auto")


class CommunitySettings(ConfigModel):
    enabled: bool = Field(False)
    interval_minutes: int = Field(30, ge=1)
    token_budget: int = Field(50_000_000, ge=0)
    seeding_agent_id: Optional[str] = None


class CoordinationLogSettings(ConfigModel):
    enabled: bool = Field(True)
    path: str = Field("logs/coordination.log", min_length=1)
    retention_days: int = Field(14, ge=1)
    rotation_mb: int = Field(10, ge=1)


class BackgroundTaskSettings(ConfigModel):
    # Each job makes many model calls; more at once costs more and loads the
    # machine more. Extra jobs wait their turn.
    max_running_per_project: int = Field(3, ge=1, le=100)
    # One page read is budgeted per link, so this bounds a job's size.
    max_links: int = Field(50, ge=1, le=1_000)
    # A job cut off by a restart reruns from the start and pays for its model
    # calls again, so by default it waits as `interrupted` for the user.
    resume_after_restart: bool = False
    # Tool work that keeps running after its run (a long command); per chat.
    max_handoffs_per_chat: int = Field(1, ge=1, le=20)


class ChatCompactionSettings(ConfigModel):
    # Turns that no longer fit the prompt are folded into one summary per chat
    # by the extraction model, after a turn ends.
    enabled: bool = True
    summary_max_tokens: int = Field(2_000, ge=100, le=20_000)
    # Wait until this many tokens have dropped out, so most turns cost nothing.
    min_dropped_tokens: int = Field(4_000, ge=1, le=200_000)
    # Most dropped text one summary pass reads; the rest waits for the next.
    max_input_tokens: int = Field(60_000, ge=1_000, le=500_000)

    @model_validator(mode="after")
    def leave_room_for_turns(self):
        # The previous summary is resent each pass; turns need the rest.
        if self.summary_max_tokens > self.max_input_tokens // 2:
            raise ValueError("summary_max_tokens must be at most half of max_input_tokens")
        return self


class IngestionNoticeSettings(ConfigModel):
    # How often a folder import's documents are checked, and how long a chat
    # waits for them before it is told the import is still running.
    poll_seconds: float = Field(10.0, ge=1.0, le=3_600.0, allow_inf_nan=False)
    max_wait_minutes: int = Field(24 * 60, ge=1, le=7 * 24 * 60)


class BrainSettings(ConfigModel):
    """The agent Brain's consolidation pass after each semantic window."""

    # One model call per window for each agent that talked in it.
    consolidation_enabled: bool = True
    # Optional model override; otherwise the extraction model.
    model: str | None = None


class WebCacheSettings(ConfigModel):
    """Web pages the agent read, kept so a later run can re-read them."""

    # Days a read page is kept; 0 turns the cache off.
    ttl_days: int = Field(7, ge=0, le=30)
    # Past this total across all projects, the oldest pages go first.
    max_total_mb: int = Field(200, ge=1, le=10_000)


class ToolSettings(ConfigModel):
    # Groups a chat gets when neither it nor its agent picks tools. Web stays
    # opt-in (research mode adds it); maintenance belongs to the Maintenance agent.
    default_groups: List[Literal["core", "web", "maintenance"]] = Field(
        default_factory=lambda: ["core"], min_length=1
    )
    # How working steps see their tools. "full" sends every enabled tool's
    # schema each step. "tiered" sends the core tools in full and lists the
    # rest one line each; the agent loads one with load_tools when it needs it.
    disclosure: Literal["full", "tiered"] = "full"


class RunEventSettings(ConfigModel):
    """Process-local event history used when a client reconnects to a run."""

    max_buffered_events: int = Field(10_000, ge=1)
    max_buffered_bytes: int = Field(8 * 1024 * 1024, ge=1_024)
    max_retained_runs: int = Field(20, ge=1)
    # A run whose last viewer left is stopped unless one reconnects in time.
    unwatched_run_grace_seconds: float = Field(120.0, ge=0, le=86_400, allow_inf_nan=False)


class RunCaptureSettings(ConfigModel):
    """Recording of agent runs for offline replay: each run's inputs and every
    tool call with its exact result, kept in Postgres. A forget erases every
    capture that could have read the forgotten messages."""

    enabled: bool = True
    max_runs_per_project: int = Field(200, ge=1, le=100_000)
    # Captures older than this are deleted, in every project of the user.
    max_age_days: int = Field(90, ge=1, le=3_650)
    # Past this, further tool results are recorded without their bodies.
    max_bytes_per_run: int = Field(8 * 1024 * 1024, ge=64 * 1024, le=256 * 1024 * 1024)


class ContainerRuntimeSettings(ConfigModel):
    socket: str = ""
    host_library_root: str = ""


class WorkspaceCommandSettings(ConfigModel):
    enabled: bool = True
    # The "minimal" profile's image, and the image of sandbox checks and
    # helper containers. Other profiles are built from core.sandbox.profiles.
    default_image: str = "docker.io/library/python:3.12-slim@sha256:12316debbfb86890f6b2d825820612741ba527ad5a44e3902759141d572bfe8f"
    # Used by projects that do not choose their own sandbox profile.
    default_profile: Literal["minimal", "full", "cpp", "go"] = "full"
    build_timeout_seconds: float = Field(1_800.0, gt=0, le=7_200, allow_inf_nan=False)
    memory_mb: int = Field(4096, ge=256, le=262_144)
    # Each long-running service (a database, a dev server) has its own cap.
    service_memory_mb: int = Field(1024, ge=128, le=262_144)
    cpus: float = Field(2.0, gt=0, le=64)
    pids: int = Field(512, ge=32, le=65_536)
    idle_minutes: int = Field(30, ge=1, le=1_440)
    check_timeout_seconds: float = Field(120.0, gt=0, le=3_600, allow_inf_nan=False)
    min_free_disk_mb: int = Field(2048, ge=0, le=1_048_576)
    disk_check_interval_seconds: float = Field(1.0, gt=0, le=60, allow_inf_nan=False)


class DeveloperSettings(ConfigModel):
    ingestion: IngestionSettings = Field(default_factory=IngestionSettings)
    jobs: JobSettings = Field(default_factory=JobSettings)
    limits: AgentLimitSettings = Field(default_factory=AgentLimitSettings)
    prompt_memory: PromptMemorySettings = Field(default_factory=PromptMemorySettings)
    background_tasks: BackgroundTaskSettings = Field(default_factory=BackgroundTaskSettings)
    tools: ToolSettings = Field(default_factory=ToolSettings)
    web_cache: WebCacheSettings = Field(default_factory=WebCacheSettings)
    brain: BrainSettings = Field(default_factory=BrainSettings)
    chat_compaction: ChatCompactionSettings = Field(default_factory=ChatCompactionSettings)
    ingestion_notices: IngestionNoticeSettings = Field(default_factory=IngestionNoticeSettings)
    run_events: RunEventSettings = Field(default_factory=RunEventSettings)
    run_capture: RunCaptureSettings = Field(default_factory=RunCaptureSettings)
    entity_resolution: EntityResolutionSettings = Field(
        default_factory=EntityResolutionSettings
    )
    extraction: ExtractionSettings = Field(default_factory=ExtractionSettings)
    search: SearchSettings = Field(default_factory=SearchSettings)
    documents: DocumentSettings = Field(default_factory=DocumentSettings)
    community: CommunitySettings = Field(default_factory=CommunitySettings)
    coordination_log: CoordinationLogSettings = Field(
        default_factory=CoordinationLogSettings
    )
    container_runtime: ContainerRuntimeSettings = Field(
        default_factory=ContainerRuntimeSettings
    )
    workspace_commands: WorkspaceCommandSettings = Field(
        default_factory=WorkspaceCommandSettings
    )


class RootConfig(ConfigModel):
    user_aliases: List[str] = Field(default_factory=list)
    # The user's IANA timezone, such as America/New_York. Memory building reads
    # each message's sent time on this clock, so "today" in a message is the
    # user's day, and the agent tells time in it. Unset means this machine's
    # zone; in Docker that is usually UTC, so set it there.
    timezone: Optional[str] = None

    @field_validator("timezone")
    @classmethod
    def _known_timezone(cls, value: Optional[str]) -> Optional[str]:
        if value is None or not value.strip():
            return None
        try:
            ZoneInfo(value.strip())
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(f"unknown timezone {value!r}; use an IANA name such as America/New_York") from exc
        return value.strip()
    llm: LLMSettings = Field(default_factory=LLMSettings)
    jev: JevSettings = Field(default_factory=JevSettings)
    search: SearchAPIKeySettings = Field(default_factory=SearchAPIKeySettings)
    developer_settings: DeveloperSettings = Field(default_factory=DeveloperSettings)
