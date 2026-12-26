from collections import OrderedDict
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional

from common.conf.domain_config import CompiledDomain
from common.exceptions import ToolExecutionError
from common.schema.agent.community_tools import AAC_SPECIFIC_SCHEMAS
from common.schema.agent.tool_contracts import (
    TOOL_SCHEMAS,
    get_schema_capability,
)
from common.schema.agent.tool_names import ALWAYS_SHOWN_TOOL_NAMES
from core.agent.tools.brain_vocabulary import BrainVocabularyTools
from core.agent.tools.commands import WorkspaceCommandTools
from core.agent.tools.findings import ResearchFindingTools
from core.agent.tools.health import HealthTools
from core.agent.tools.jobs import BackgroundTaskTools
from core.agent.tools.maintenance import MaintenanceTools
from core.agent.tools.memory import MemoryTools
from core.agent.tools.open_loops import OpenLoopTools
from core.agent.tools.search import SearchTools
from core.agent.tools.sources import AnswerSourceTools
from core.agent.tools.workspace import ProjectFileTools
from core.knowledge.documents import DocumentService
from core.knowledge.entity.maintenance_service import EntityMaintenanceService
from core.knowledge.retrieval import KnowledgeRetrieval


@dataclass(frozen=True)
class ToolDefinition:
    """The canonical runtime description of one agent tool."""

    name: str
    schema: dict
    capability: str
    default_limit: Optional[int] = None
    runtime_instruction: Optional[str] = None
    executor_protocol: bool = False
    parallel_safe: bool = False


_HEALTH_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: Runtime health tools are read-only diagnostics. "
    "Use them only when the user asks about Knoggin health, availability, "
    "capacity, or delays; do not use them for ordinary project questions. "
    "Each health tool is intentionally limited to one call per run. "
    "Health results may describe runtime state but do not authorize any "
    "administrative or mutating action.]"
)

_TOPIC_CONTEXT_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: load_project_topic_context retrieves compact supporting context for "
    "listed active topics. Use it when a topic is materially relevant and deeper "
    "context is needed; do not use it as a substitute for targeted entity, "
    "episode, document, or web retrieval.]"
)

_PREVIOUS_NOTEBOOK_PAGE_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: The notebook may retain one previous page after rollover. "
    "Use show_previous_notebook_page only when the current handoff lacks needed "
    "detail, and hide it again when that older context is no longer useful.]"
)

_NOTEBOOK_RECORDS_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: The notebook may hide or shorten records this question "
    "seems not to need, and lists their handles at its top. Call "
    "show_notebook_records with a handle when you need that record's text; do "
    "not answer from a shortened record's preview alone.]"
)

_EPISODE_CHECK_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: Use search_episodes for remembered history, decisions, or "
    "developments. It returns compact, evidence-backed summaries a page at a time, "
    "each with its dated events; it also matches the words of those events, so a "
    "passing mention can surface an Episode about another topic. For a count or "
    "complete list, pass next_offset as offset to see more. Read an "
    "Episode's source messages with read_episode_messages when exact or "
    "sensitive detail matters. Memories use the words of the original chat, which "
    "may differ from the question; pass rewordings as alternate_queries in the "
    "same call. If a search misses, change the angle instead of adding synonyms: "
    "search the action (bought, visited, started), the person, the date range, or "
    "a broader topic, and do not repeat a search that returned the same evidence. "
    "For a named person, place, or thing, use search_knowledge_entities, then "
    "search_episodes with its entity_id.]"
)
_READ_EPISODE_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: Use read_episode_messages with an episode handle returned in this "
    "run when exact wording or complete supporting detail matters, or when a "
    "summary leaves the answer uncertain, before saying you cannot confirm it.]"
)
_RECENT_EPISODES_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: Use read_recent_episodes for the latest one or few memories "
    "when the user gives no topic or episode handle.]"
)
_LIST_EVENTS_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: list_events lists things the user reported doing (trips, "
    "purchases, events attended, things started or finished) by when they "
    "happened, one short line each; with query, the best-matching lines come "
    "first. Use it to order events, to find what happened "
    "in a time span, and to count. Each line is one mention, so the same event "
    "mentioned twice appears twice: merge duplicates before counting. A kind "
    "filter also returns events labeled other; decide whether each one fits. Read the source Episode when wording or details matter.]"
)
_ENTITY_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: Use search_knowledge_entities to discover stable entity IDs and scoped "
    "profiles before an ID-based follow-up.]"
)
_CONNECTIONS_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: get_entity_relationships returns observed relationship evidence, not "
    "an unqualified current-state claim. Preserve its qualifications and support.]"
)
_ACTIVITY_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: get_entity_recent_activity is for bounded temporal questions such "
    "as recent changes or activity in a stated time window.]"
)
_MESSAGE_SEARCH_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: search_knowledge_messages is raw durable-text retrieval. Use it when "
    "structured memory is insufficient, then assess the returned context.]"
)
_PATH_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: find_relationship_path traces a bounded relationship path. Treat its "
    "observation support as historical evidence rather than a current-state claim.]"
)
_OBSERVATION_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: read_relationship_observation_evidence expands one returned observation "
    "handle when its historical support needs verification.]"
)
_WEB_SEARCH_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: search_web returns discovery snippets, not read evidence. "
    "Use it to find promising sources for an explicit investigation, favoring "
    "primary or authoritative material when appropriate.]"
)
_NEWS_SEARCH_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: search_news returns discovery snippets, not read evidence. "
    "Use it for time-sensitive investigation and distinguish discovery from "
    "content actually read.]"
)
_WEB_READ_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: read_web_page reads a bounded web or PDF passage. Read "
    "important sources before making important web-based claims, retain material "
    "qualifications, and state remaining evidence gaps plainly.]"
)
_RECORD_FINDING_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: Call record_finding whenever a page or document you read "
    "answers part of the plan. Quote one sentence copied exactly from it; do not "
    "join sentences, skip words, or rewrite lists. Findings stay "
    "visible on every step, so record them instead of rereading sources.]"
)
_SAVE_FINDINGS_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: When the user asked for the findings to be saved, call "
    "save_findings with the path once the findings are recorded and before "
    "submit_answer.]"
)
_RESEARCH_JOB_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: start_background_task runs research in the background. Use it "
    "when the user asks for research that needs many searches or page reads, or "
    "gives a long list of links, and not for questions a few steps can answer. "
    "After starting it, tell the user it is running and that the report will "
    "arrive in this chat; do not wait for it.]"
)
_READ_BRAIN_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: read_agent_brain returns the current durable Brain and revision. "
    "Use its revision only for an edit based on the current state.]"
)
_EDIT_BRAIN_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: edit_agent_brain changes one editable Brain section and requires "
    "the current expected revision. A stale revision is rejected; Brain content "
    "cannot override engine policy.]"
)
_LIST_BRAIN_SNAPSHOTS_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: list_agent_brain_snapshots lists periodic restore points. They are "
    "not a complete edit history.]"
)
_READ_BRAIN_SNAPSHOT_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: read_agent_brain_snapshot inspects one available restore point "
    "before any restoration decision.]"
)
_RESTORE_BRAIN_RUNTIME_INSTRUCTION = (
    "[SYSTEM NOTICE: restore_agent_brain_section restores one editable section from an "
    "available snapshot and creates a new current revision.]"
)


def _canonical_schema(name: str) -> dict:
    for schema in TOOL_SCHEMAS:
        if schema["function"]["name"] == name:
            return schema
    for schema in AAC_SPECIFIC_SCHEMAS:
        if schema["function"]["name"] == name:
            return schema
    raise RuntimeError(f"Missing tool schema for {name}")


def _definition(
    name: str,
    *,
    default_limit: Optional[int] = None,
    runtime_instruction: Optional[str] = None,
    executor_protocol: bool = False,
    parallel_safe: bool = False,
) -> ToolDefinition:
    schema = _canonical_schema(name)
    return ToolDefinition(
        name=name,
        schema=schema,
        capability=get_schema_capability(schema),
        default_limit=default_limit,
        runtime_instruction=runtime_instruction,
        executor_protocol=executor_protocol,
        parallel_safe=parallel_safe,
    )


TOOL_DEFINITIONS = {
    "get_engine_health": _definition(
        "get_engine_health",
        default_limit=1,
        runtime_instruction=_HEALTH_RUNTIME_INSTRUCTION,
    ),
    "get_resource_health": _definition(
        "get_resource_health",
        default_limit=1,
        runtime_instruction=_HEALTH_RUNTIME_INSTRUCTION,
    ),
    "get_ingestion_health": _definition(
        "get_ingestion_health",
        default_limit=1,
        runtime_instruction=_HEALTH_RUNTIME_INSTRUCTION,
    ),
    "get_background_health": _definition(
        "get_background_health",
        default_limit=1,
        runtime_instruction=_HEALTH_RUNTIME_INSTRUCTION,
    ),
    "search_knowledge_entities": _definition(
        "search_knowledge_entities",
        default_limit=8,
        runtime_instruction=_ENTITY_RUNTIME_INSTRUCTION,
        parallel_safe=True,
    ),
    "load_project_topic_context": _definition(
        "load_project_topic_context",
        default_limit=2,
        runtime_instruction=_TOPIC_CONTEXT_RUNTIME_INSTRUCTION,
    ),
    "get_entity_relationships": _definition(
        "get_entity_relationships",
        default_limit=8,
        runtime_instruction=_CONNECTIONS_RUNTIME_INSTRUCTION,
    ),
    "find_relationship_path": _definition(
        "find_relationship_path",
        default_limit=8,
        runtime_instruction=_PATH_RUNTIME_INSTRUCTION,
    ),
    "read_relationship_observation_evidence": _definition(
        "read_relationship_observation_evidence",
        default_limit=4,
        runtime_instruction=_OBSERVATION_RUNTIME_INSTRUCTION,
    ),
    "search_knowledge_messages": _definition(
        "search_knowledge_messages",
        default_limit=6,
        runtime_instruction=_MESSAGE_SEARCH_RUNTIME_INSTRUCTION,
        parallel_safe=True,
    ),
    "get_entity_recent_activity": _definition(
        "get_entity_recent_activity",
        default_limit=8,
        runtime_instruction=_ACTIVITY_RUNTIME_INSTRUCTION,
    ),
    "request_clarification": _definition(
        "request_clarification",
        executor_protocol=True,
    ),
    "show_previous_notebook_page": _definition(
        "show_previous_notebook_page",
        default_limit=4,
        runtime_instruction=_PREVIOUS_NOTEBOOK_PAGE_RUNTIME_INSTRUCTION,
    ),
    "show_notebook_records": _definition(
        "show_notebook_records",
        default_limit=6,
        runtime_instruction=_NOTEBOOK_RECORDS_RUNTIME_INSTRUCTION,
    ),
    "load_tools": _definition("load_tools", default_limit=4),
    "search_episodes": _definition(
        "search_episodes",
        default_limit=6,
        runtime_instruction=_EPISODE_CHECK_RUNTIME_INSTRUCTION,
        parallel_safe=True,
    ),
    "read_episode_messages": _definition(
        "read_episode_messages",
        default_limit=4,
        runtime_instruction=_READ_EPISODE_RUNTIME_INSTRUCTION,
    ),
    "read_recent_episodes": _definition(
        "read_recent_episodes",
        default_limit=4,
        runtime_instruction=_RECENT_EPISODES_RUNTIME_INSTRUCTION,
    ),
    "list_events": _definition(
        "list_events",
        default_limit=4,
        runtime_instruction=_LIST_EVENTS_RUNTIME_INSTRUCTION,
    ),
    "list_answer_sources": _definition("list_answer_sources", default_limit=3),
    "add_open_loop": _definition("add_open_loop", default_limit=3),
    "close_open_loop": _definition("close_open_loop", default_limit=5),
    "grep_project_files": _definition("grep_project_files", default_limit=6),
    "read_agent_brain": _definition(
        "read_agent_brain",
        default_limit=4,
        runtime_instruction=_READ_BRAIN_RUNTIME_INSTRUCTION,
    ),
    "list_agent_brain_snapshots": _definition(
        "list_agent_brain_snapshots",
        default_limit=4,
        runtime_instruction=_LIST_BRAIN_SNAPSHOTS_RUNTIME_INSTRUCTION,
    ),
    "read_agent_brain_snapshot": _definition(
        "read_agent_brain_snapshot",
        default_limit=4,
        runtime_instruction=_READ_BRAIN_SNAPSHOT_RUNTIME_INSTRUCTION,
    ),
    "edit_agent_brain": _definition(
        "edit_agent_brain",
        default_limit=2,
        runtime_instruction=_EDIT_BRAIN_RUNTIME_INSTRUCTION,
    ),
    "restore_agent_brain_section": _definition(
        "restore_agent_brain_section",
        default_limit=2,
        runtime_instruction=_RESTORE_BRAIN_RUNTIME_INSTRUCTION,
    ),
    "list_project_documents": _definition("list_project_documents", default_limit=4),
    "get_project_document_info": _definition("get_project_document_info", default_limit=6),
    "read_project_document": _definition("read_project_document", default_limit=6),
    "search_project_documents": _definition(
        "search_project_documents", default_limit=8, parallel_safe=True
    ),
    "search_web": _definition(
        "search_web",
        default_limit=8,
        runtime_instruction=_WEB_SEARCH_RUNTIME_INSTRUCTION,
    ),
    "search_news": _definition(
        "search_news",
        default_limit=8,
        runtime_instruction=_NEWS_SEARCH_RUNTIME_INSTRUCTION,
    ),
    "read_web_page": _definition(
        "read_web_page",
        default_limit=6,
        runtime_instruction=_WEB_READ_RUNTIME_INSTRUCTION,
    ),
    "record_finding": _definition(
        "record_finding", runtime_instruction=_RECORD_FINDING_RUNTIME_INSTRUCTION,
    ),
    "save_findings": _definition(
        "save_findings", default_limit=2,
        runtime_instruction=_SAVE_FINDINGS_RUNTIME_INSTRUCTION,
    ),
    "start_background_task": _definition(
        "start_background_task",
        default_limit=3,
        runtime_instruction=_RESEARCH_JOB_RUNTIME_INSTRUCTION,
    ),
    "list_background_tasks": _definition("list_background_tasks", default_limit=2),
    "cancel_background_task": _definition("cancel_background_task", default_limit=3),
    "set_research_plan": _definition(
        "set_research_plan", executor_protocol=True
    ),
    "submit_answer": _definition("submit_answer", executor_protocol=True),
    "inspect_duplicate_entities": _definition("inspect_duplicate_entities"),
    "advise_entity_merge": _definition("advise_entity_merge", default_limit=3),
    "propose_entity_merge": _definition("propose_entity_merge"),
    "report_relationship_conflict": _definition("report_relationship_conflict"),
    "list_project_files": _definition("list_project_files", default_limit=4),
    "run_workspace_command": _definition("run_workspace_command", default_limit=4),
    "run_approved_command": _definition("run_approved_command", default_limit=4),
    "list_command_workspaces": _definition("list_command_workspaces", default_limit=2),
    "start_service": _definition("start_service", default_limit=3),
    "list_services": _definition("list_services", default_limit=4),
    "stop_service": _definition("stop_service", default_limit=3),
    "read_project_file": _definition("read_project_file", default_limit=4),
    "create_project_file": _definition(
        "create_project_file",
        default_limit=2,
    ),
    "update_project_file": _definition(
        "update_project_file",
        default_limit=2,
    ),
    "append_project_file": _definition(
        "append_project_file",
        default_limit=2,
    ),
    "move_project_file": _definition("move_project_file", default_limit=2),
    "delete_project_file": _definition("delete_project_file", default_limit=2),
    "create_project_folder": _definition("create_project_folder", default_limit=2),
    "save_community_insight": _definition("save_community_insight", default_limit=4),
    "spawn_community_specialist": _definition("spawn_community_specialist", default_limit=2),
    "search_community_insights": _definition("search_community_insights", default_limit=4),
    "vote_community_insight": _definition("vote_community_insight", default_limit=4),
    "remove_community_insight_vote": _definition("remove_community_insight_vote", default_limit=4),
    "consult_community_specialist": _definition("consult_community_specialist", default_limit=2),
}


def get_tool_definition(tool_name: str) -> Optional[ToolDefinition]:
    return TOOL_DEFINITIONS.get(tool_name)


def get_default_tool_limits() -> Dict[str, int]:
    return {
        name: definition.default_limit
        for name, definition in TOOL_DEFINITIONS.items()
        if definition.default_limit is not None
    }


def get_registered_tool_names() -> frozenset[str]:
    """Return every callable tool name owned by the runtime registry."""

    return frozenset(TOOL_DEFINITIONS)


def get_tool_schemas(
    enabled_tools: list[str] | tuple[str, ...] | None = None,
    additional_schemas: Iterable[dict] = (),
) -> list[dict]:
    """Resolve model-visible schemas from canonical definitions for one run."""

    enabled_set = set(enabled_tools) if enabled_tools is not None else None
    additional = tuple(additional_schemas)
    _validate_additional_schemas(additional)
    overrides = {
        schema["function"]["name"]: schema
        for schema in additional
        if schema.get("function", {}).get("name") in TOOL_DEFINITIONS
    }
    for name, schema in overrides.items():
        if get_schema_capability(schema) != TOOL_DEFINITIONS[name].capability:
            raise ValueError(
                f"Tool schema override for '{name}' changes its capability"
            )
    filtered: list[dict] = []
    selected_names: set[str] = set()
    for base_schema in TOOL_SCHEMAS:
        name = base_schema["function"]["name"]
        definition = TOOL_DEFINITIONS[name]
        schema = overrides.get(name, definition.schema)
        if definition.executor_protocol:
            filtered.append(schema)
            selected_names.add(name)
            continue

        is_enabled = enabled_set is None or name in enabled_set
        if is_enabled:
            filtered.append(schema)
            selected_names.add(name)

    for schema in additional:
        name = schema.get("function", {}).get("name")
        if name and name not in selected_names:
            filtered.append(schema)
            selected_names.add(name)
    return filtered


def _validate_additional_schemas(schemas: Iterable[dict]) -> None:
    """Ensure every extra model-visible schema has an engine implementation."""

    seen: set[str] = set()
    for schema in schemas:
        if not isinstance(schema, dict):
            raise ValueError("Additional tool schemas must be objects")
        function = schema.get("function")
        if not isinstance(function, dict):
            raise ValueError("Additional tool schemas require a function object")
        name = function.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Additional tool schemas require a tool name")
        if name in seen:
            raise ValueError(f"Duplicate additional tool schema: {name}")
        seen.add(name)

        definition = TOOL_DEFINITIONS.get(name)
        if definition is None:
            raise ValueError(
                f"Additional tool schema '{name}' has no registered implementation"
            )
        if get_schema_capability(schema) != definition.capability:
            raise ValueError(
                f"Tool schema override for '{name}' changes its capability"
            )

        if definition.executor_protocol:
            continue
        parameters = function.get("parameters")
        properties = (
            parameters.get("properties", {})
            if isinstance(parameters, dict)
            else None
        )
        if not isinstance(properties, dict):
            raise ValueError(
                f"Additional tool schema '{name}' has invalid parameters"
            )
        expected = set(
            definition.schema["function"]
            .get("parameters", {})
            .get("properties", {})
        )
        if set(properties) != expected:
            raise ValueError(
                f"Additional tool schema '{name}' does not match its registered "
                "dispatch parameters"
            )


def get_runtime_instructions(schemas: Iterable[dict]) -> str:
    instructions = []
    for schema in schemas:
        name = schema.get("function", {}).get("name")
        definition = get_tool_definition(name) if name else None
        instruction = definition.runtime_instruction if definition else None
        if instruction and instruction not in instructions:
            instructions.append(instruction)
    return "\n\n".join(instructions)


_CATALOGUE_HEADING = (
    "More tools. Call load_tools once with every one you expect to need, such "
    "as a list tool and the tool that acts on what it lists; their full "
    "parameters show from the next step:"
)
# Lines that say better than a tool's first sentence when to reach for it.
# Measured: on "is the research I started finished?" agents searched memory
# instead of checking background tasks.
_CATALOGUE_LINES = {
    "list_background_tasks": (
        "Check tasks running in the background, such as research the user "
        "started earlier: whether each is running, done or cancelled"
    ),
    "get_entity_recent_activity": (
        "What a person or other entity has been doing lately; takes the id "
        "search_knowledge_entities returns"
    ),
    "list_agent_brain_snapshots": (
        "List saved earlier versions of your Brain, to see or undo a change to it"
    ),
}
_CATALOGUE_LINE_LIMIT = 110


def _catalogue_line(schema: dict) -> str:
    """A tool's name and the first sentence of what it does."""

    function = schema.get("function", {})
    if function.get("name") in _CATALOGUE_LINES:
        return f"- {function['name']}: {_CATALOGUE_LINES[function['name']]}"
    description = " ".join(str(function.get("description") or "").split())
    first = description.split(". ", 1)[0].rstrip(".")
    if len(first) > _CATALOGUE_LINE_LIMIT:
        first = first[: _CATALOGUE_LINE_LIMIT - 1].rstrip() + "…"
    return f"- {function.get('name')}: {first}"


def is_always_shown(name: str) -> bool:
    """A tool a tiered step shows in full whether or not it was loaded."""

    definition = get_tool_definition(name)
    return name in ALWAYS_SHOWN_TOOL_NAMES or bool(definition and definition.executor_protocol)


def tiered_runtime_instructions(callable_schemas: Iterable[dict], shown_schemas: Iterable[dict]) -> str:
    """Instructions for a tiered step: the shown tools' own instructions, the
    notices about tools the run lacks, and one line for each other tool.

    The list keeps every listed tool, loaded or not, so it only changes when
    the run's tools do and the provider can keep caching the prompt start.
    """

    callable_schemas = tuple(callable_schemas)
    listed = [
        _catalogue_line(schema) for schema in callable_schemas
        if not is_always_shown(schema["function"]["name"])
    ]
    names = {schema["function"]["name"] for schema in callable_schemas}
    return "\n\n".join(part for part in (
        get_runtime_instructions(shown_schemas),
        _missing_tools_notice(names),
        "\n".join([_CATALOGUE_HEADING, *listed]) if listed else "",
    ) if part)


_WEB_OFF_NOTICE = (
    "[SYSTEM NOTICE: Web tools are off in this chat. If the user asks to search "
    "the web, read a link, or research in the background, say so right away and "
    "tell them to use research mode or turn on the web tool group; do not keep "
    "searching memory for what only the web has.]"
)
_MAINTENANCE_ELSEWHERE_NOTICE = (
    "[SYSTEM NOTICE: Health checks and memory repairs belong to the Maintenance "
    "agent. If the user asks for them, tell them to switch to it.]"
)


def _missing_tools_notice(tool_names) -> str:
    """Tell the agent which asks it cannot serve, so it says so instead of
    searching memory for answers only a missing tool has."""

    notices = []
    if "read_web_page" not in tool_names:
        notices.append(_WEB_OFF_NOTICE)
    if "get_ingestion_health" not in tool_names:
        notices.append(_MAINTENANCE_ELSEWHERE_NOTICE)
    return "\n\n".join(notices)


@dataclass(frozen=True)
class ToolPermissions:
    user_name: str
    agent_id: str
    project_id: str
    audit_project_id: str | None
    session_id: str
    run_id: str
    allowed_tools: frozenset[str]

    def authorize(self, tool_name: str, capability: str) -> Optional[str]:
        if tool_name not in self.allowed_tools:
            return f"Tool '{tool_name}' is not enabled for this run"
        return None


@dataclass(frozen=True)
class ToolRuntime:
    """The immutable tool policy snapshot used by one AgentRun."""

    schemas: tuple[dict, ...]
    permissions: ToolPermissions
    runtime_instructions: str
    max_graph_results: int


def build_tool_runtime(
    *,
    enabled_tools: list[str] | tuple[str, ...] | None,
    additional_schemas: Iterable[dict],
    user_name: str,
    agent_id: str,
    project_id: str,
    audit_project_id: str | None,
    session_id: str,
    run_id: str,
    max_graph_results: int,
) -> ToolRuntime:
    if (
        not isinstance(max_graph_results, int)
        or isinstance(max_graph_results, bool)
        or max_graph_results <= 0
    ):
        raise ValueError("max_graph_results must be a positive integer")
    schemas = tuple(
        get_tool_schemas(
            enabled_tools,
            additional_schemas=additional_schemas,
        )
    )
    schema_map = {schema["function"]["name"]: schema for schema in schemas}
    permissions = ToolPermissions(
        user_name=user_name,
        agent_id=agent_id,
        project_id=project_id,
        audit_project_id=audit_project_id,
        session_id=session_id,
        run_id=run_id,
        allowed_tools=frozenset(schema_map),
    )
    return ToolRuntime(
        schemas=schemas,
        permissions=permissions,
        runtime_instructions="\n\n".join(
            part for part in (get_runtime_instructions(schemas), _missing_tools_notice(schema_map))
            if part
        ),
        max_graph_results=max_graph_results,
    )


def install_tool_runtime(
    tools,
    runtime: ToolRuntime,
    references: Dict[str, str],
) -> None:
    """Bind a run's fixed tool policy and local references to its Tools object."""

    tools.active_tool_schemas = {
        schema["function"]["name"]: schema for schema in runtime.schemas
    }
    tools.tool_authorization = runtime.permissions
    tools.short_uuid_references = references
    tools.max_graph_results = runtime.max_graph_results


def validate_registry_contract() -> None:
    schemas = [*TOOL_SCHEMAS, *AAC_SPECIFIC_SCHEMAS]
    schema_names = {schema["function"]["name"] for schema in schemas}
    duplicate_names = {
        name
        for name in schema_names
        if sum(schema["function"]["name"] == name for schema in schemas) > 1
    }
    # Community discussion supplies a narrower presentation of the same tool.
    duplicate_names.discard("edit_agent_brain")
    if duplicate_names:
        raise RuntimeError(f"Duplicate tool schemas: {sorted(duplicate_names)}")

    definition_names = set(TOOL_DEFINITIONS)
    if definition_names != schema_names:
        raise RuntimeError(
            "Tool definition contract mismatch: "
            f"missing={sorted(schema_names - definition_names)}, "
            f"extra={sorted(definition_names - schema_names)}"
        )

    for name, definition in TOOL_DEFINITIONS.items():
        if definition.name != name:
            raise RuntimeError(f"Tool definition key/name mismatch: {name}")
        if definition.schema["function"]["name"] != name:
            raise RuntimeError(f"Tool definition '{name}' schema mismatch")
        if definition.capability != get_schema_capability(definition.schema):
            raise RuntimeError(f"Tool definition '{name}' capability mismatch")
        if definition.executor_protocol:
            continue
        if name in {
            schema["function"]["name"] for schema in AAC_SPECIFIC_SCHEMAS
        }:
            continue
        if not callable(getattr(Tools, name, None)):
            raise RuntimeError(
                f"Tool '{name}' has no concrete method '{name}'"
            )


def validate_tool_owner(owner: type, schemas: Iterable[dict]) -> None:
    """Validate additional tool methods against their concrete composition."""

    missing = sorted(
        schema["function"]["name"]
        for schema in schemas
        if not callable(getattr(owner, schema["function"]["name"], None))
    )
    if missing:
        raise RuntimeError(
            f"{owner.__name__} is missing registered tool methods: {missing}"
        )


class Tools(
    SearchTools,
    MemoryTools,
    MaintenanceTools,
    HealthTools,
    ProjectFileTools,
    WorkspaceCommandTools,
    BackgroundTaskTools,
    ResearchFindingTools,
    AnswerSourceTools,
    BrainVocabularyTools,
    OpenLoopTools,
):
    def __init__(
        self,
        user_name: str,
        project_id: str,
        session_id: str,
        compiled_domain: Optional[CompiledDomain] = None,
        search_config: Optional[dict] = None,
        document_service: Optional[DocumentService] = None,
        document_focus: Optional[dict] = None,
        knowledge_retrieval: Optional[KnowledgeRetrieval] = None,
        knowledge_store=None,
        postgres=None,
        agent_id: Optional[str] = None,
        health_service=None,
        entity_maintenance_service: Optional[EntityMaintenanceService] = None,
        project_maintenance_service=None,
        background_tasks=None,
        sandbox=None,
    ):
        if knowledge_store is None or postgres is None:
            raise ValueError("Tools requires explicit knowledge_store and postgres")
        if knowledge_retrieval is None:
            raise ValueError("Tools requires a project-scoped KnowledgeRetrieval")

        self.session_id = session_id
        self.knowledge_store = knowledge_store
        self.knowledge_retrieval = knowledge_retrieval
        self.postgres = postgres
        self.user_name = user_name
        self.project_id = project_id
        self.compiled_domain = compiled_domain
        self.document_service = document_service
        self.document_focus = document_focus
        self.search_cfg = search_config or {}
        self.agent_id = agent_id or "AGENT_IDENTITY"
        self.tool_authorization: Optional[ToolPermissions] = None
        self.active_tool_schemas: Dict[str, dict] = {}
        self.max_graph_results = 40
        self.short_uuid_references: Dict[str, str] = {}
        self.run_notebook = None
        self.health_service = health_service
        # Global entity maintenance is application-owned. Read-only/community
        # tool compositions intentionally leave it unavailable rather than
        # constructing an uncoordinated service instance here.
        self.entity_maintenance_service = entity_maintenance_service
        self.project_maintenance_service = project_maintenance_service
        self.background_tasks = background_tasks
        self.sandbox = sandbox
        self.agent_run = None

        self._http_client = None
        self._web_page_client = None
        self._web_page_snapshots = OrderedDict()
        self._web_page_snapshot_aliases: Dict[str, str] = {}

    # Internal-memory tools are formatting/argument adapters only. Retrieval
    # policy, ranking, and evidence expansion live in the
    # project-scoped KnowledgeRetrieval service.
    async def search_knowledge_messages(self, query: str, limit: int = None):
        return await self.knowledge_retrieval.search_messages(
            await self._expanded_query("search_knowledge_messages", query),
            session_id=self.session_id,
            limit=limit,
        )

    async def search_knowledge_entities(self, query: str, limit: int = None):
        return await self.knowledge_retrieval.search_entities(query, limit=limit)

    async def get_entity_relationships(self, entity_id: int):
        return await self.knowledge_retrieval.get_connections(
            entity_id,
            session_id=self.session_id,
            limit=self.max_graph_results,
        )

    async def get_entity_recent_activity(self, entity_id: int, hours: int = None):
        return await self.knowledge_retrieval.get_recent_activity(
            entity_id, session_id=self.session_id, hours=hours
        )

    async def search_episodes(
        self,
        query: str,
        entity_id: Optional[int] = None,
        after: Optional[str] = None,
        before: Optional[str] = None,
        alternate_queries: Optional[List[str]] = None,
        offset: int = 0,
        limit: Optional[int] = None,
    ):
        # A learned rewording goes first: only the first few alternates run.
        learned = await self._reworded_queries("search_episodes", query)
        return await self.knowledge_retrieval.episode_check(
            query,
            alternate_queries=[*learned, *(alternate_queries or [])] or None,
            offset=offset,
            limit=limit,
            session_id=self.session_id,
            entity_id=entity_id,
            after=after,
            before=before,
            # A run without message search must not get raw messages this way.
            raw_fallback=(
                self.tool_authorization is None
                or "search_knowledge_messages" in self.tool_authorization.allowed_tools
            ),
        )

    async def read_episode_messages(self, episode_id: str):
        return await self.knowledge_retrieval.read_episode(
            episode_id, session_id=self.session_id
        )

    async def read_recent_episodes(
        self,
        limit: int = 2,
        after: Optional[str] = None,
        before: Optional[str] = None,
        offset: int = 0,
    ):
        return await self.knowledge_retrieval.read_recent_episodes(
            session_id=self.session_id,
            limit=limit,
            after=after,
            before=before,
            offset=offset,
        )

    async def list_events(
        self,
        after: Optional[str] = None,
        before: Optional[str] = None,
        kind: Optional[str] = None,
        query: Optional[str] = None,
        offset: int = 0,
    ):
        return await self.knowledge_retrieval.list_events(
            session_id=self.session_id,
            after=after,
            before=before,
            kind=kind,
            query=query,
            offset=offset,
        )

    async def find_relationship_path(self, entity_a_id: int, entity_b_id: int):
        return await self.knowledge_retrieval.find_relationship_path(
            entity_a_id, entity_b_id, session_id=self.session_id
        )

    async def read_relationship_observation_evidence(self, observation_id: int):
        return await self.knowledge_retrieval.read_observation_evidence(
            observation_id
        )

    async def load_project_topic_context(self, topics: list[str]) -> dict:
        """Load full bounded context for validated active project topics."""

        if self.compiled_domain is None:
            raise ToolExecutionError(
                "load_project_topic_context",
                "Topic context is unavailable because this run has no project domain.",
            )

        normalized_topics: list[str] = []
        invalid_topics: list[str] = []
        for topic in topics:
            normalized = self.compiled_domain.normalize_topic(topic)
            if normalized is None:
                invalid_topics.append(topic)
            elif normalized not in normalized_topics:
                normalized_topics.append(normalized)

        if invalid_topics:
            raise ToolExecutionError(
                "load_project_topic_context",
                "Unknown or inactive topic(s): " + ", ".join(invalid_topics),
            )

        return await self.knowledge_retrieval.get_hot_topic_context(
            normalized_topics,
            session_id=self.session_id,
        )

    async def show_previous_notebook_page(self, show: bool = False) -> dict:
        """Toggle the one retained notebook page for subsequent model turns."""

        if self.run_notebook is None:
            raise ToolExecutionError(
                "show_previous_notebook_page",
                "The run notebook is unavailable.",
            )
        visible = self.run_notebook.set_previous_page_visibility(show)
        return {
            "available": self.run_notebook.previous_page is not None,
            "show_previous": visible,
        }

    async def show_notebook_records(self, handles: list[str]) -> dict:
        """Show hidden or shortened notebook records in full from the next step."""

        run = getattr(self, "agent_run", None)
        if self.run_notebook is None or run is None:
            raise ToolExecutionError(
                "show_notebook_records", "The run notebook is unavailable.",
            )
        shown, unknown = [], []
        for handle in handles:
            reference = self.run_notebook.resolve_reference(handle)
            if reference is None:
                unknown.append(handle)
            else:
                run.reopened_references.add(reference)
                shown.append(handle)
        return {"shown": shown, "unknown": unknown}

    async def load_tools(self, names: list[str]) -> dict:
        """Show listed tools' full schemas from the next step on."""

        run = getattr(self, "agent_run", None)
        if run is None:
            raise ToolExecutionError("load_tools", "Tools load only inside a run.")
        enabled = set(getattr(self, "active_tool_schemas", None) or {})
        loaded, unavailable = [], []
        for name in names:
            name = str(name).strip()
            if name in enabled and name != "load_tools":
                if not is_always_shown(name):
                    run.loaded_tools.add(name)
                loaded.append(name)
            else:
                unavailable.append(name)
        return {"loaded": loaded, "unavailable": unavailable}

    async def get_document_manifest(self):
        """Get indexed documents for prompt context."""
        if not self.document_service:
            return []
        documents = await self.document_service.list_documents()
        return [
            document
            for document in documents
            if document.get("status") == "indexed"
        ]

    async def close(self):
        if self._http_client is not None:
            await self._http_client.aclose()
            self._http_client = None
        if self._web_page_client is not None:
            await self._web_page_client.aclose()
            self._web_page_client = None
        self._web_page_snapshots.clear()
        self._web_page_snapshot_aliases.clear()


validate_registry_contract()
