"""Small JEV contracts shared by configuration, ingestion, and transport."""

from __future__ import annotations

from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

Capability = Literal[
    "identity", "classification", "board", "relationship_support", "visibility",
    "settings", "tool_preload",
]
CAPABILITIES = frozenset((
    "identity", "classification", "board", "relationship_support", "visibility",
    "settings", "tool_preload",
))
Mode = Literal["disabled", "observe", "active"]
Probability = Annotated[float, Field(ge=0, le=1, allow_inf_nan=False, strict=True)]


class JevModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class JevPolicy(JevModel):
    """Serializable admitted policy; contains no credentials or endpoint."""

    identity_mode: Mode = "disabled"
    classification_mode: Mode = "disabled"
    board_mode: Mode = "observe"
    # Forget cleanup: when the model finds a relationship's remaining messages
    # no longer show it, a confident JEV "shown" keeps it. JEV can only stop a
    # deletion, never cause one, so a wrong answer costs little and there is
    # no observe stage: disabled, or active.
    relationship_support_mode: Literal["disabled", "active"] = "disabled"
    relationship_support_min_choice_confidence: Probability = 0.85
    relationship_support_min_choice_probability: Probability = 0.8
    # Notebook visibility: before an agent step, how much of each notebook
    # record the model sees for this question. Only the rendering changes and
    # a wrong level lasts one step (the agent can reopen a record), so there
    # is no observe stage. Off until replayed runs show it helps.
    visibility_mode: Literal["disabled", "active"] = "disabled"
    visibility_min_choice_confidence: Probability = 0.7
    # Its own budget per agent run, apart from ingestion's per-window one.
    visibility_max_calls_per_run: int = Field(12, ge=1, le=100)
    # The most one step waits for its levels; unanswered records show as usual.
    visibility_step_seconds: float = Field(3, gt=0, le=30, allow_inf_nan=False)
    # Run settings from what the user says ("quick answer", "go deeper"), for
    # a run whose research mode the user did not choose. Observe logs the
    # choice without using it. Only the user's own words are asked about.
    settings_mode: Mode = "disabled"
    # "Is this message asking to change how the agent works?" must be this
    # likely before the depth is asked at all.
    settings_min_check_noul: Probability = 0.8
    # A lighter run applies on less confidence than a heavier one.
    settings_min_decrease_confidence: Probability = 0.7
    settings_min_increase_confidence: Probability = 0.85
    # The deepest mode JEV may pick on its own; a deeper ask stops here.
    settings_max_auto_mode: Literal["normal", "research", "deep_research"] = "research"
    # The most a run's start waits for the choice.
    settings_seconds: float = Field(2, gt=0, le=30, allow_inf_nan=False)
    # Tiered tools: at a run's start, which groups of listed tools the user's
    # message will likely need, so a step does not spend a call loading them.
    # Observe logs the groups without loading them.
    tool_preload_mode: Mode = "disabled"
    # How likely a group must be needed before it is loaded. At 0.7 about
    # half the groups loaded went unused; a group left out is loaded by the
    # step when needed, so the bar is set high.
    tool_preload_min_noul: Probability = 0.85
    # The most a run's start waits for the groups.
    tool_preload_seconds: float = Field(2, gt=0, le=30, allow_inf_nan=False)
    model: str = Field(
        "jev-1.13.0",
        pattern=r"^(?:jev-\d+\.\d+\.\d+|typesafe/jev-\d+\.\d+)$",
    )
    identity_question_version: Literal["identity-v1"] = "identity-v1"
    classification_question_version: Literal[
        "classification-v1", "classification-v2"
    ] = "classification-v2"
    classification_acceptance_policy_version: Literal[
        "disabled", "override-positive-v1"
    ] = "disabled"
    classification_min_choice_confidence: Probability = 0.85
    classification_min_choice_probability: Probability = 0.85
    classification_min_probability_margin: Probability = 0.5
    classification_min_evidence_noul: Probability = 0.8
    acceptance_policy_version: Literal[
        "observe-v1", "identity-positive-v1"
    ] = "observe-v1"
    identity_min_choice_confidence: Probability = 0.9
    identity_min_choice_probability: Probability = 0.8
    identity_min_probability_margin: Probability = 0.2
    identity_min_evidence_noul: Probability = 0.8
    max_candidates: int = Field(8, ge=1, le=50)
    # In observe, the share of rule-based matches also asked of JEV, to audit
    # how often a reuse is wrong. A mention whose candidates the rules turned
    # down is always asked.
    identity_match_sample_rate: float = Field(0.1, ge=0, le=1, allow_inf_nan=False)
    max_calls_per_window: int = Field(12, ge=1, le=100)
    max_questions_per_request: int = Field(16, ge=1, le=100)
    max_options_per_choice: int = Field(64, ge=2, le=255)
    max_request_bytes: int = Field(24_000, ge=256, le=32_000)
    request_timeout_seconds: float = Field(5, gt=0, le=30, allow_inf_nan=False)
    total_timeout_seconds: float = Field(12, gt=0, le=60, allow_inf_nan=False)
    max_elapsed_seconds_per_window: float = Field(30, gt=0, le=300, allow_inf_nan=False)
    accounting_timeout_seconds: float = Field(2, gt=0, le=10, allow_inf_nan=False)
    max_retries: int = Field(1, ge=0, le=3)

    @model_validator(mode="after")
    def validate_timeouts(self):
        if self.request_timeout_seconds > self.total_timeout_seconds:
            raise ValueError("request timeout must fit within total timeout")
        return self

    def mode_for(self, capability: Capability) -> Mode:
        if capability not in CAPABILITIES:
            raise ValueError("Unknown JEV capability")
        return getattr(self, f"{capability}_mode")


class JevSettings(JevPolicy):
    # The API key is read from JEV_API_KEY (common.api_keys), never saved.
    endpoint: str = "https://api.typesafe.ai/v1/systemone"
    shutdown_timeout_seconds: float = Field(5, gt=0, le=30, allow_inf_nan=False)

    @field_validator("endpoint")
    @classmethod
    def validate_endpoint(cls, value):
        from urllib.parse import urlsplit

        parsed = urlsplit(value)
        is_typesafe = parsed.path.endswith("/v1/systemone")
        is_openrouter = (
            parsed.hostname == "openrouter.ai"
            and parsed.path == "/api/alpha/decisions"
        )
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
            or not (is_typesafe or is_openrouter)
        ):
            raise ValueError(
                "JEV endpoint must be an HTTPS /v1/systemone URL or the "
                "OpenRouter Decisions API"
            )
        return value

    def capture_policy(self) -> JevPolicy:
        return JevPolicy.model_validate(
            self.model_dump(exclude={"endpoint", "shutdown_timeout_seconds"})
        )


class ChoiceQuestion(JevModel):
    type: Literal["choice"] = "choice"
    instructions: str = Field(min_length=1)
    criteria: dict[str, str | None] = Field(min_length=2, max_length=255)

    @field_validator("criteria")
    @classmethod
    def validate_keys(cls, value):
        if any(not key.strip() for key in value):
            raise ValueError("Choice options must have nonblank handles")
        return value


class NoulQuestion(JevModel):
    type: Literal["noul"] = "noul"
    instructions: str = Field(min_length=1)


Question = Annotated[ChoiceQuestion | NoulQuestion, Field(discriminator="type")]


class ChoiceAnswer(JevModel):
    type: Literal["choice"]
    choice: str
    probabilities: dict[str, Probability]
    confidence: Probability


class NoulAnswer(JevModel):
    type: Literal["noul"]
    noul: Probability


Answer = Annotated[ChoiceAnswer | NoulAnswer, Field(discriminator="type")]


class JevProviderModel(BaseModel):
    """What the provider returns. Fields it adds later (OpenRouter's usage now
    carries is_byok and cost_details) are ignored rather than failing every
    call; the answers themselves are still checked strictly."""

    model_config = ConfigDict(extra="ignore", frozen=True)


class JevUsage(JevProviderModel):
    input_tokens: int = Field(ge=0, strict=True)
    output_tokens: int = Field(ge=0, strict=True)
    cost: float | None = Field(None, ge=0, allow_inf_nan=False)


class JevResponse(JevProviderModel):
    model: str = Field(min_length=1)
    answers: dict[str, Answer]
    usage: JevUsage
    id: str | None = None
    provider: str | None = None


class JevResult(JevModel):
    outcome: Literal["available", "unavailable", "skipped"]
    reason: str | None = None
    response: JevResponse | None = None
    attempts: int = 0
    elapsed_seconds: float = 0
    reported_model: str | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    cost_usd: float | None = None
    approximate_usage: bool = False
    accounting_pending: bool = False


class JevDecisionRecord(JevModel):
    """Private decision provenance, not proof or an accepted classification.

    This JSON-serializable contract is stored only through the scoped semantic
    commit writers after they revalidate its evidence and frozen policy.
    """

    capability: Capability
    mode: Mode
    project_id: str = Field(min_length=1)
    window_id: UUID
    pass_number: int = Field(ge=1, le=2)
    occurrence_key: str = Field(min_length=1)
    # The Episode messages that contain the mention.
    evidence_message_ids: tuple[int, ...]
    domain_version: int = Field(ge=0)
    question_version: str
    acceptance_policy_version: str
    pinned_model: str
    option_mapping: dict[str, str]
    result: JevResult
    baseline_outcome: str
    acceptance_status: Literal[
        "proposed",
        "accepted",
        "rejected",
        "unavailable",
        "conflicting",
        "indeterminate",
    ] = "proposed"

    @model_validator(mode="after")
    def observe_cannot_accept(self):
        if self.mode != "active" and self.acceptance_status == "accepted":
            raise ValueError("Only active judgments may be accepted")
        return self
