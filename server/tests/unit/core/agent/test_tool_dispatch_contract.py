from types import SimpleNamespace

import pytest
from loguru import logger

from common.exceptions import StorageReadError, ToolExecutionError
from common.schema.agent.tool_contracts import (
    TOOL_SCHEMAS_BY_NAME,
)
from core.agent.notebook import RunNotebook
from core.agent.tool_runtime import (
    _safe_finish_tool_audit,
    _tool_argument_metadata,
    execute_tool,
)
from core.agent.tools.memory import MemoryTools
from core.agent.tools.registry import (
    Tools,
    build_tool_runtime,
    get_tool_definition,
    get_tool_schemas,
)


class DispatchTools:
    def __init__(self):
        self.calls = []

    async def search_knowledge_messages(self, query, limit=None):
        self.calls.append(("search_knowledge_messages", query, limit))
        return [{"id": "msg_1"}]

    async def search_knowledge_entities(self, query, limit=None):
        self.calls.append(("search_knowledge_entities", query, limit))
        return [{"id": 1, "query": query}]

    async def load_project_topic_context(self, topics):
        self.calls.append(("load_project_topic_context", topics))
        return {
            topic: {"entities": [{"name": topic}], "messages": []}
            for topic in topics
        }

    async def get_entity_recent_activity(self, entity_id, hours=None):
        self.calls.append(("get_entity_recent_activity", entity_id, hours))
        return [{"entity_id": entity_id}]

    async def search_episodes(self, query, entity_id=None):
        self.calls.append(("search_episodes", query, entity_id))
        return {"resolution": "exact"}

    async def read_episode_messages(self, episode_id):
        self.calls.append(("read_episode_messages", episode_id))
        return [{"id": episode_id}]

    async def read_relationship_observation_evidence(self, observation_id):
        self.calls.append(("read_relationship_observation_evidence", observation_id))
        return {
            "subject": {
                "kind": "relationship_observation",
                "identifier": str(observation_id),
            }
        }

    async def read_project_document(
        self,
        document_id=None,
        relative_path=None,
        start_line=1,
        end_line=None,
    ):
        self.calls.append(
            ("read_project_document", document_id, relative_path, start_line, end_line)
        )
        return [{"document_id": document_id, "content": "lines"}]

    async def read_web_page(
        self, url, start_line=None, max_lines=150, query=None, page_number=None
    ):
        self.calls.append(
            ("read_web_page", url, start_line, max_lines, query, page_number)
        )
        return [{"url": url, "content": "page lines"}]


    async def broken(self):
        raise RuntimeError("private stored passage from tool")

    async def broken_storage(self):
        raise StorageReadError("message search")

    async def legacy_error(self):
        return {"error": "The requested operation is unavailable"}


def test_tool_argument_logs_contain_only_bounded_metadata():
    secret = "do-not-log-this-secret"
    content = "private brain content"

    metadata = _tool_argument_metadata(
        {
            "content": content,
            "api_key": secret,
            "limit": 5,
        },
        {"content", "api_key", "limit"},
    )

    rendered = str(metadata)
    assert content not in rendered
    assert secret not in rendered
    assert metadata == {
        "api_key": {"type": "str", "redacted": True},
        "content": {"type": "str", "size": len(content)},
        "limit": {"type": "int"},
    }


@pytest.mark.no_network
async def test_tool_call_log_does_not_copy_unknown_model_argument_keys():
    private_key = "private stored source passage used as an invalid field"
    logged = []
    sink = logger.add(lambda message: logged.append(str(message)))
    try:
        with pytest.raises(ToolExecutionError) as failure:
            await execute_tool(
                DispatchTools(),
                "load_project_topic_context",
                {"topics": ["Work"], private_key: "ignored"},
            )
    finally:
        logger.remove(sink)

    assert private_key not in "".join(logged)
    assert private_key not in failure.value.message
    assert any("'_unknown_fields': {'count': 1}" in line for line in logged)


@pytest.mark.no_network
async def test_execute_tool_dispatches_known_tools_and_coerces_schema_types():
    tools = DispatchTools()

    result = await execute_tool(
        tools,
        "search_knowledge_messages",
        {"query": 1234, "limit": "5"},
    )
    activity = await execute_tool(
        tools,
        "get_entity_recent_activity",
        {"entity_id": "7", "hours": "48"},
    )
    entity = await execute_tool(
        tools,
        "search_knowledge_entities",
        {"query": 99, "limit": "2"},
    )
    topic_context = await execute_tool(
        tools,
        "load_project_topic_context",
        {"topics": ["Work", "Finance"]},
    )
    file_content = await execute_tool(
        tools,
        "read_project_document",
        {"document_id": "file-1", "start_line": "2", "end_line": "4"},
    )
    page_content = await execute_tool(
        tools,
        "read_web_page",
        {"url": "https://example.test/report", "start_line": "2", "max_lines": "5"},
    )
    targeted_page_content = await execute_tool(
        tools,
        "read_web_page",
        {"url": "https://example.test/report", "query": "cost assumptions"},
    )
    pdf_page_content = await execute_tool(
        tools,
        "read_web_page",
        {"url": "https://example.test/report.pdf", "page_number": "2"},
    )
    episode = await execute_tool(
        tools,
        "search_episodes",
        {"query": "What changed?", "entity_id": "7"},
    )
    expanded_episode = await execute_tool(
        tools,
        "read_episode_messages",
        {"episode_id": 42},
    )
    observation = await execute_tool(
        tools,
        "read_relationship_observation_evidence",
        {"observation_id": "17"},
    )

    assert result == {"data": [{"id": "msg_1"}]}
    assert activity == {"data": [{"entity_id": 7}]}
    assert entity == {"data": [{"id": 1, "query": "99"}]}
    assert topic_context == {
        "data": {
            "Work": {"entities": [{"name": "Work"}], "messages": []},
            "Finance": {"entities": [{"name": "Finance"}], "messages": []},
        }
    }
    assert file_content == {
        "data": [{"document_id": "file-1", "content": "lines"}]
    }
    assert page_content == {
        "data": [{"url": "https://example.test/report", "content": "page lines"}]
    }
    assert targeted_page_content == {
        "data": [{"url": "https://example.test/report", "content": "page lines"}]
    }
    assert pdf_page_content == {
        "data": [{"url": "https://example.test/report.pdf", "content": "page lines"}]
    }
    assert episode == {"data": {"resolution": "exact"}}
    assert expanded_episode == {"data": [{"id": "42"}]}
    assert observation == {
        "data": {
            "subject": {
                "kind": "relationship_observation",
                "identifier": "17",
            }
        }
    }
    assert tools.calls == [
        ("search_knowledge_messages", "1234", 5),
        ("get_entity_recent_activity", 7, 48),
        ("search_knowledge_entities", "99", 2),
        ("load_project_topic_context", ["Work", "Finance"]),
        ("read_project_document", "file-1", None, 2, 4),
        ("read_web_page", "https://example.test/report", 2, 5, None, None),
        (
            "read_web_page",
            "https://example.test/report",
            None,
            150,
            "cost assumptions",
            None,
        ),
        ("read_web_page", "https://example.test/report.pdf", None, 150, None, 2),
        ("search_episodes", "What changed?", 7),
        ("read_episode_messages", "42"),
        ("read_relationship_observation_evidence", 17),
    ]


@pytest.mark.no_network
async def test_previous_notebook_page_tool_toggles_model_visibility():
    notebook = RunNotebook()
    notebook.apply(
        "search_knowledge_messages",
        {"data": [{"id": "m1", "message": "older evidence"}]},
    )
    notebook.rollover()
    tools = object.__new__(Tools)
    tools.run_notebook = notebook

    shown = await execute_tool(tools, "show_previous_notebook_page", {"show": True})
    hidden = await execute_tool(
        tools, "show_previous_notebook_page", {"show": False}
    )

    assert shown == {"data": {"available": True, "show_previous": True}}
    assert hidden == {"data": {"available": True, "show_previous": False}}


@pytest.mark.no_network
def test_read_web_page_registry_definition_matches_schema_and_default_limit():
    definition = get_tool_definition("read_web_page")

    assert definition is not None
    assert definition.default_limit == 6
    assert definition.schema == TOOL_SCHEMAS_BY_NAME["read_web_page"]
    assert definition.executor_protocol is False
    assert definition.parallel_safe is False


@pytest.mark.no_network
def test_only_explicit_stateless_retrieval_tools_are_parallel_safe():
    assert get_tool_definition("search_knowledge_messages").parallel_safe is True
    assert get_tool_definition("search_knowledge_entities").parallel_safe is True
    assert get_tool_definition("search_episodes").parallel_safe is True
    assert get_tool_definition("search_project_documents").parallel_safe is True
    assert get_tool_definition("read_web_page").parallel_safe is False
    assert get_tool_definition("edit_agent_brain").parallel_safe is False


@pytest.mark.no_network
@pytest.mark.parametrize("invalid_limit", [0, True, "4"])
def test_tool_runtime_rejects_invalid_graph_result_limits(invalid_limit):
    with pytest.raises(ValueError, match="max_graph_results must be a positive integer"):
        build_tool_runtime(
            enabled_tools=None,
            additional_schemas=(),
            user_name="ada",
            agent_id="agent-1",
            project_id="project-1",
            audit_project_id=None,
            session_id="session-1",
            run_id="run-1",
            max_graph_results=invalid_limit,
        )


@pytest.mark.no_network
def test_entity_search_schema_routes_memory_questions_to_episode_check_first():
    description = TOOL_SCHEMAS_BY_NAME["search_knowledge_entities"]["function"]["description"]

    assert "search_episodes first" in description
    assert "starting point for almost every query" not in description


@pytest.mark.no_network
def test_read_web_page_is_available_by_default_and_allowlists_opt_in_explicitly():
    default_names = {
        schema["function"]["name"] for schema in get_tool_schemas()
    }
    search_only_names = {
        schema["function"]["name"]
        for schema in get_tool_schemas(enabled_tools=["search_web"])
    }
    enabled_names = {
        schema["function"]["name"]
        for schema in get_tool_schemas(enabled_tools=["read_web_page"])
    }

    assert "read_web_page" in default_names
    assert "read_web_page" not in search_only_names
    assert "read_web_page" in enabled_names


@pytest.mark.no_network
async def test_execute_tool_rejects_executor_control_operations():
    tools = DispatchTools()

    with pytest.raises(ToolExecutionError, match="Unknown tool"):
        await execute_tool(
            tools,
            "request_clarification",
            {"question": "Which project?"},
        )

    assert tools.calls == []


@pytest.mark.no_network
def test_request_replanning_is_not_an_agent_tool():
    assert "request_replanning" not in TOOL_SCHEMAS_BY_NAME


@pytest.mark.no_network
async def test_execute_tool_raises_for_unknown_or_missing_methods():
    tools = DispatchTools()

    with pytest.raises(ToolExecutionError) as unknown:
        await execute_tool(tools, "not_a_tool", {})

    assert unknown.value.details["tool"] == "not_a_tool"
    assert "Unknown tool" in unknown.value.message

    with pytest.raises(ToolExecutionError) as missing:
        await execute_tool(tools, "edit_agent_brain", {
            "section": "Role",
            "content": "updated",
            "expected_revision": 1,
        })

    assert missing.value.details["tool"] == "edit_agent_brain"
    assert "Tool method not found" in missing.value.message


@pytest.mark.no_network
async def test_execute_tool_rejects_direct_entity_merge_bypass():
    tools = DispatchTools()

    with pytest.raises(ToolExecutionError) as direct_merge:
        await execute_tool(
            tools,
            "merge_entities",
            {"primary_id": 2, "duplicate_id": 3},
        )

    assert direct_merge.value.details["tool"] == "merge_entities"
    assert "Unknown tool" in direct_merge.value.message


@pytest.mark.no_network
async def test_execute_tool_preserves_typed_local_reference_failure():
    tools = DispatchTools()
    tools.short_uuid_references = {}

    with pytest.raises(ToolExecutionError) as captured:
        await execute_tool(
            tools,
            "read_episode_messages",
            {"episode_id": "wrong_1"},
        )

    assert captured.value.details["reason"] == "local_reference_invalid"
    assert captured.value.retryable is False


@pytest.mark.no_network
async def test_execute_tool_keeps_canonical_constraints_with_weaker_override():
    tools = DispatchTools()
    canonical = get_tool_definition("read_episode_messages").schema
    override = {
        **canonical,
        "function": {
            **canonical["function"],
            "parameters": {
                **canonical["function"]["parameters"],
                "required": [],
            },
        },
    }
    tools.active_tool_schemas = {"read_episode_messages": override}

    with pytest.raises(ToolExecutionError, match="episode_id is required"):
        await execute_tool(tools, "read_episode_messages", {})


@pytest.mark.no_network
async def test_execute_tool_wraps_tool_method_exceptions(monkeypatch):
    tools = DispatchTools()

    monkeypatch.setattr(
        "core.agent.tool_runtime.get_tool_definition",
        lambda name: (
            SimpleNamespace(
                name="broken",
                executor_protocol=False,
                schema={
                    "function": {
                        "capability": "read",
                        "parameters": {"type": "object"},
                    }
                },
                capability="read",
            )
            if name == "broken_tool"
            else None
        ),
    )

    logged = []
    sink = logger.add(lambda message: logged.append(str(message)))
    try:
        with pytest.raises(ToolExecutionError) as exc:
            await execute_tool(tools, "broken_tool", {})
    finally:
        logger.remove(sink)

    assert exc.value.details["tool"] == "broken_tool"
    assert "Tool execution failed" in exc.value.message
    assert exc.value.retryable is False
    assert exc.value.details["retryable"] is False
    assert "private stored passage from tool" not in "".join(logged)
    assert any("RuntimeError" in line for line in logged)


@pytest.mark.no_network
async def test_tool_audit_completion_failure_does_not_log_private_result():
    class FailingPostgres:
        async def execute(self, _query, _params):
            raise RuntimeError("private persisted audit result")

    logged = []
    sink = logger.add(lambda message: logged.append(str(message)))
    try:
        await _safe_finish_tool_audit(
            SimpleNamespace(postgres=FailingPostgres()),
            "audit-1",
            status="succeeded",
            result={"content": "private persisted audit result"},
        )
    finally:
        logger.remove(sink)

    assert any("RuntimeError" in line for line in logged)
    assert "private persisted audit result" not in "".join(logged)


@pytest.mark.no_network
async def test_execute_tool_marks_transient_storage_failures_retryable(monkeypatch):
    tools = DispatchTools()

    monkeypatch.setattr(
        "core.agent.tool_runtime.get_tool_definition",
        lambda name: (
            SimpleNamespace(
                name="broken_storage",
                executor_protocol=False,
                schema={
                    "function": {
                        "capability": "read",
                        "parameters": {"type": "object"},
                    }
                },
                capability="read",
            )
            if name == "broken_storage_tool"
            else None
        ),
    )

    with pytest.raises(ToolExecutionError) as exc:
        await execute_tool(tools, "broken_storage_tool", {})

    assert exc.value.retryable is True
    assert exc.value.details["retryable"] is True


@pytest.mark.no_network
async def test_execute_tool_rejects_legacy_error_data(monkeypatch):
    tools = DispatchTools()
    monkeypatch.setattr(
        "core.agent.tool_runtime.get_tool_definition",
        lambda name: (
            SimpleNamespace(
                name="legacy_error",
                executor_protocol=False,
                schema={
                    "function": {
                        "capability": "read",
                        "parameters": {"type": "object"},
                    }
                },
                capability="read",
            )
            if name == "legacy_error_tool"
            else None
        ),
    )

    with pytest.raises(ToolExecutionError, match="operation is unavailable"):
        await execute_tool(tools, "legacy_error_tool", {})


class RecordingPostgres:
    def __init__(self):
        self.rows = [
            {
                "brain": "## Role\nOld role\n",
                "persona": "Careful assistant",
                "brain_revision": 1,
            }
        ]
        self.fetch_calls = []
        self.execute_calls = []

    async def fetch_all(self, query, params):
        self.fetch_calls.append((query, params))
        return self.rows

    async def execute(self, query, params):
        self.execute_calls.append((query, params))
        self.rows[0]["brain"] = params["content"]
        self.rows[0]["brain_revision"] += 1
        return 1


class MemoryToolHarness(MemoryTools):
    def __init__(self, postgres=None, agent_id="agent-1"):
        self.postgres = postgres
        self.agent_id = agent_id
        self.user_name = "ada"


@pytest.mark.no_network
async def test_memory_tools_read_and_edit_agent_brain_with_configured_postgres():
    postgres = RecordingPostgres()
    tools = MemoryToolHarness(postgres)

    brain = await tools.read_agent_brain()
    edited = await tools.edit_agent_brain(
        "Behavioral Directives",
        "Ada prefers scoped tests",
        expected_revision=1,
    )

    assert brain["revision"] == 1
    assert "Old role" in brain["content"]
    assert edited == {
        "success": True,
        "section": "Behavioral Directives",
        "revision": 2,
        "message": "Brain section updated.",
        "snapshot_created": False,
    }
    assert postgres.fetch_calls
    assert postgres.execute_calls[0][1]["agent_id"] == "agent-1"
    assert "Ada prefers scoped tests" in postgres.execute_calls[0][1]["content"]


@pytest.mark.no_network
async def test_memory_tools_return_clean_defaults_without_active_agent():
    tools = MemoryToolHarness(postgres=None, agent_id=None)

    operations = (
        tools.read_agent_brain(),
        tools.list_agent_brain_snapshots(),
        tools.read_agent_brain_snapshot(1),
        tools.edit_agent_brain("Behavioral Directives", "note", 1),
        tools.restore_agent_brain_section("Behavioral Directives", 1, 1),
    )
    for operation in operations:
        with pytest.raises(ToolExecutionError, match="No durable agent identity"):
            await operation


def test_every_tool_schema_is_accepted_by_strict_providers():
    """OpenAI rejects a tool whose parameters are not a plain top-level object."""
    from common.schema.agent.tool_contracts import TOOL_SCHEMAS

    rejected = {"oneOf", "anyOf", "allOf", "enum", "const", "not"}
    for schema in TOOL_SCHEMAS:
        parameters = schema["function"]["parameters"]
        assert parameters.get("type") == "object", schema["function"]["name"]
        assert not rejected & set(parameters), schema["function"]["name"]


@pytest.mark.no_network
async def test_execute_tool_rejects_misspelled_argument_names():
    # A dropped misspelling would run the tool unfiltered and look like success.
    with pytest.raises(ToolExecutionError) as failure:
        await execute_tool(
            DispatchTools(),
            "search_knowledge_messages",
            {"query": "trip", "limt": 3},
        )

    assert "unknown argument name" in failure.value.message
    assert "limit" in failure.value.message
    assert "limt" not in failure.value.message


@pytest.mark.no_network
@pytest.mark.parametrize("raised", [ValueError, PermissionError])
async def test_execute_tool_passes_expected_tool_errors_to_the_model(
    monkeypatch, raised
):
    class Tools(DispatchTools):
        async def guarded(self):
            raise raised("This file may hold keys; ask the user first.")

    monkeypatch.setattr(
        "core.agent.tool_runtime.get_tool_definition",
        lambda name: (
            SimpleNamespace(
                name="guarded",
                executor_protocol=False,
                schema={
                    "function": {
                        "capability": "read",
                        "parameters": {"type": "object"},
                    }
                },
                capability="read",
            )
            if name == "guarded_tool"
            else None
        ),
    )

    with pytest.raises(ToolExecutionError) as exc:
        await execute_tool(Tools(), "guarded_tool", {})

    assert "This file may hold keys" in exc.value.message
    assert exc.value.details["nonfatal"] is True
