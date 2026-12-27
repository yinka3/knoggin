"""Portable agent tool-name contracts used by configuration validation."""

from common.schema.agent.community_tools import AAC_SPECIFIC_SCHEMAS
from common.schema.agent.tool_contracts import TOOL_SCHEMAS


def get_configurable_tool_names() -> frozenset[str]:
    """Return every tool name that may be referenced by config overrides.

    The runtime registry owns dispatch and default limits.  Configuration only
    needs the portable schema-level name contract, which keeps the common
    configuration layer independent from runtime tool implementations.
    """

    schemas = (*TOOL_SCHEMAS, *AAC_SPECIFIC_SCHEMAS)
    return frozenset(
        schema["function"]["name"]
        for schema in schemas
        if isinstance(schema.get("function"), dict)
        and isinstance(schema["function"].get("name"), str)
    )


JOB_TOOL_NAMES = frozenset(
    {"start_background_task", "list_background_tasks", "cancel_background_task"}
)
# Tools whose results are text from the web.
WEB_CONTENT_TOOL_NAMES = frozenset({"search_web", "search_news", "read_web_page"})
# Background tasks are core: a normal-mode task needs no web access.
WEB_TOOL_NAMES = WEB_CONTENT_TOOL_NAMES
MAINTENANCE_TOOL_NAMES = frozenset({
    "get_engine_health", "get_resource_health", "get_ingestion_health",
    "get_background_health", "inspect_duplicate_entities", "advise_entity_merge",
    "propose_entity_merge", "report_relationship_conflict",
})


# Tiered disclosure (developer_settings.tools.disclosure): the tools a working
# step always sees in full. Every other enabled tool is listed one line each,
# and load_tools shows its schema for the rest of the run.
LOAD_TOOLS_TOOL_NAME = "load_tools"
ALWAYS_SHOWN_TOOL_NAMES = frozenset({
    # Ending a run, asking the user, and planning research.
    "submit_answer", "request_clarification", "set_research_plan",
    # Reading memory and documents: most steps are these.
    "search_knowledge_messages", "search_project_documents", "read_project_document",
    "search_episodes", "read_episode_messages", "read_recent_episodes",
    "search_knowledge_entities", "load_project_topic_context",
    # The run notebook.
    "show_notebook_records", "show_previous_notebook_page",
    # Whether earlier work is done: models asked "is the research finished?"
    # search memory instead of loading this. It takes no arguments.
    "list_background_tasks",
    # Web and research, when the run has them at all.
    "search_web", "search_news", "read_web_page", "record_finding",
    LOAD_TOOLS_TOOL_NAME,
})


def tool_groups() -> dict[str, frozenset[str]]:
    """Named tool sets that agents, chats and runs may enable by name. Core is
    everything that is neither web access nor memory maintenance."""

    every = frozenset(schema["function"]["name"] for schema in TOOL_SCHEMAS)
    return {
        "core": every - WEB_TOOL_NAMES - MAINTENANCE_TOOL_NAMES,
        "web": WEB_TOOL_NAMES,
        "maintenance": MAINTENANCE_TOOL_NAMES,
    }


def expand_tool_groups(names) -> tuple[str, ...]:
    """Replace group names with their tools, keeping first-seen order."""

    groups = tool_groups()
    expanded: dict[str, None] = {}
    for name in names:
        for tool in sorted(groups[name]) if name in groups else (name,):
            expanded.setdefault(tool)
    return tuple(expanded)


# The only writes research may make: saving its findings to project files.
RESEARCH_WRITE_TOOL_NAMES = frozenset(
    {"create_project_file", "append_project_file", "create_project_folder", "save_findings"}
)
# Tools that only make sense inside a research run.
RESEARCH_ONLY_TOOL_NAMES = frozenset({"record_finding", "save_findings"})
_NOT_FOR_RESEARCH_JOBS = frozenset({"runtime:health", "maintenance", "jobs"})


def research_run_blocked_tool_names() -> frozenset[str]:
    """Tools no research run gets: every write except saving findings (so no
    Brain edits, maintenance, or overwriting, moving, or deleting files), and
    no starting jobs, which measured runs did to themselves when replanning."""

    return JOB_TOOL_NAMES | frozenset(
        schema["function"]["name"]
        for schema in TOOL_SCHEMAS
        if schema["function"]["capability"] != "read"
        and schema["function"]["name"] not in RESEARCH_WRITE_TOOL_NAMES
    )


def research_task_tool_names() -> tuple[str, ...]:
    """Tools a background research run may use: reads (without health or
    maintenance tools) plus saving findings to project files."""

    return tuple(
        schema["function"]["name"]
        for schema in TOOL_SCHEMAS
        if (
            schema["function"]["capability"] == "read"
            and not _NOT_FOR_RESEARCH_JOBS & set(schema["function"].get("tags", ()))
        )
        or schema["function"]["name"] in RESEARCH_WRITE_TOOL_NAMES
    )
