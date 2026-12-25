"""Internal agent execution-event contracts, independent of API transport."""

from typing import (
    Annotated,
    Any,
    Dict,
    List,
    Literal,
    NotRequired,
    Optional,
    TypedDict,
    Union,
)

from pydantic import ConfigDict, Field, StrictBool, StrictInt, TypeAdapter

from common.schema.agent.research import ResearchMode


class _StrictStreamDict(TypedDict):
    """Typed dictionary that also forbids unknown keys during validation."""

    __pydantic_config__ = ConfigDict(extra="forbid")


NonNegativeInt = Annotated[StrictInt, Field(ge=0)]
NonBlankString = Annotated[str, Field(min_length=1)]


class StreamUsage(_StrictStreamDict):
    prompt_tokens: NonNegativeInt
    completion_tokens: NonNegativeInt
    total_tokens: NonNegativeInt
    approximate: StrictBool


class StreamToolCall(_StrictStreamDict):
    name: str
    arguments: str
    id: NotRequired[str]


class ContentData(_StrictStreamDict):
    content: str


class TokenEvent(_StrictStreamDict):
    event: Literal["token"]
    data: ContentData


class ThinkingEvent(_StrictStreamDict):
    event: Literal["thinking"]
    data: ContentData


class ToolCallsData(_StrictStreamDict):
    content: str
    calls: List[StreamToolCall]


class ToolCallsEvent(_StrictStreamDict):
    event: Literal["tool_calls"]
    data: ToolCallsData


class StepCompletedData(_StrictStreamDict):
    content: str
    usage: StreamUsage


class StepCompletedEvent(_StrictStreamDict):
    event: Literal["step_completed"]
    data: StepCompletedData


class StepErrorData(_StrictStreamDict):
    message: str
    kind: Literal["provider", "formatting"]
    code: NotRequired[Literal["llm_budget_exhausted", "prompt_budget_exceeded", "provider_context_limit", "model_not_configured"]]
    retryable: NotRequired[StrictBool]
    usage: NotRequired[StreamUsage]


class StepErrorEvent(_StrictStreamDict):
    event: Literal["step_error"]
    data: StepErrorData


InternalAgentStreamEvent = Union[
    TokenEvent,
    ThinkingEvent,
    ToolCallsEvent,
    StepCompletedEvent,
    StepErrorEvent,
]


class ToolStartData(_StrictStreamDict):
    tool: NonBlankString
    args: Dict[str, Any]
    thinking: Optional[str]
    call_id: NonBlankString


class ToolStartEvent(_StrictStreamDict):
    event: Literal["tool_start"]
    data: ToolStartData


class ToolEndData(_StrictStreamDict):
    tool: NonBlankString
    result: Any
    call_id: NonBlankString


class ToolEndEvent(_StrictStreamDict):
    event: Literal["tool_end"]
    data: ToolEndData


class ToolErrorData(_StrictStreamDict):
    tool: NonBlankString
    error: NonBlankString
    call_id: NonBlankString
    code: NotRequired[Literal["tool_failed", "workspace_conflict"]]
    retryable: NotRequired[StrictBool]


class ToolErrorEvent(_StrictStreamDict):
    event: Literal["tool_error"]
    data: ToolErrorData


class CommandOutputData(_StrictStreamDict):
    tool: NonBlankString
    call_id: NonBlankString
    stream: Literal["stdout", "stderr"]
    text: str


class CommandOutputEvent(_StrictStreamDict):
    event: Literal["command_output"]
    data: CommandOutputData


class CommandStatusData(_StrictStreamDict):
    tool: NonBlankString
    call_id: NonBlankString
    message: str
    timeout_seconds: NonNegativeInt


class CommandStatusEvent(_StrictStreamDict):
    event: Literal["command_status"]
    data: CommandStatusData


class ResponseData(_StrictStreamDict):
    content: str
    usage: StreamUsage
    sources_consulted: NotRequired[List[Dict[str, Any]]]
    # Internal engine handoff.  Public run projections will expose a narrower
    # artifact reference/read contract once the API layer is added.
    artifact: NotRequired[Dict[str, Any]]
    research_mode: NotRequired[ResearchMode]
    fallback: NotRequired[StrictBool]
    # Internal orchestration handoff. SessionRuntime removes this before it
    # exposes the persisted response to its caller.
    resolved_agent_id: NotRequired[NonBlankString]


class ResponseEvent(_StrictStreamDict):
    event: Literal["response"]
    data: ResponseData


class ClarificationData(_StrictStreamDict):
    question: NonBlankString
    usage: NotRequired[StreamUsage]
    fallback: NotRequired[StrictBool]
    sources_consulted: NotRequired[List[Dict[str, Any]]]
    assistant_message_id: NotRequired[NonNegativeInt]
    source_ref_ids: NotRequired[List[str]]


class ClarificationEvent(_StrictStreamDict):
    event: Literal["clarification"]
    data: ClarificationData


class ErrorData(_StrictStreamDict):
    message: NonBlankString
    code: NotRequired[Literal["llm_budget_exhausted", "prompt_budget_exceeded", "provider_context_limit", "model_not_configured", "workspace_conflict"]]
    retryable: NotRequired[StrictBool]


class ErrorEvent(_StrictStreamDict):
    event: Literal["error"]
    data: ErrorData


class SteerAppliedData(_StrictStreamDict):
    steer_id: str


class SteerAppliedEvent(_StrictStreamDict):
    event: Literal["steer_applied"]
    data: SteerAppliedData


class PromptBudgetSelectedData(_StrictStreamDict):
    agent_id: NonBlankString
    model: NonBlankString
    budget: Dict[str, Any]


class PromptBudgetSelectedEvent(_StrictStreamDict):
    event: Literal["prompt_budget_selected"]
    data: PromptBudgetSelectedData


class RunSettingsChosenData(_StrictStreamDict):
    """JEV chose this run's depth from the user's words; the client can
    offer to undo it by sending the run again with a research mode."""

    depth: Literal["quick", "research", "deep_research"]
    research_mode: ResearchMode
    confidence: float
    # A lasting change the user seemed to ask for; never saved by itself.
    proposed_default: NotRequired[str]


class RunSettingsChosenEvent(_StrictStreamDict):
    event: Literal["run_settings_chosen"]
    data: RunSettingsChosenData


# These events are engine-internal. API routes translate them into public
# HTTP/SSE events rather than serializing this union directly.
AgentExecutionEvent = Union[
    TokenEvent,
    ThinkingEvent,
    ToolStartEvent,
    ToolEndEvent,
    ToolErrorEvent,
    CommandOutputEvent,
    CommandStatusEvent,
    ResponseEvent,
    ClarificationEvent,
    ErrorEvent,
    SteerAppliedEvent,
    PromptBudgetSelectedEvent,
    RunSettingsChosenEvent,
]

AgentStreamEvent = Union[InternalAgentStreamEvent, AgentExecutionEvent]

_agent_execution_event_adapter = TypeAdapter(AgentExecutionEvent)


def validate_agent_execution_event(event: object) -> Dict[str, Any]:
    """Validate one event inside the engine execution boundary."""

    return _agent_execution_event_adapter.validate_python(event)
