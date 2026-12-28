import hashlib
from types import SimpleNamespace

import pytest

from common.exceptions import ToolExecutionError
from common.schema.agent.tool_contracts import (
    REVERSIBLE_WRITE_CAPABILITY,
    TOOL_SCHEMAS_BY_NAME,
    get_schema_capability,
    validate_tool_arguments,
)
from core.agent.tool_runtime import execute_tool
from core.agent.tools.document_search import DocumentSearchTools
from core.agent.tools.registry import ToolPermissions, get_default_tool_limits
from core.agent.tools.workspace import ProjectFileTools


class FakeDocumentService:
    def __init__(self):
        self.calls = []
        self.project_id = "project-1"
        self.registered_documents = {}

    async def grep_project_files(self, text, *, path_prefix=None, case_sensitive=False, max_matches=30):
        self.calls.append(("grep", path_prefix))
        return {"matches": [], "truncated": False}

    async def list_project_files(self, *, path_prefix=None, limit=100):
        self.calls.append(("list", path_prefix, limit))
        return [{"relative_path": "notes.md", "content_hash": "a" * 64}]

    async def read_project_file(self, path, **kwargs):
        self.calls.append(("read", path, kwargs))
        return {"relative_path": path, "content": "hello\n"}

    async def get_document_info(self, *, relative_path=None, document_id=None):
        self.calls.append(("document_info", relative_path, document_id))
        if relative_path in self.registered_documents:
            return self.registered_documents[relative_path]
        raise FileNotFoundError("Document not found")

    async def create_project_file(self, path, content, *, derived_from_web=False):
        self.derived_from_web = derived_from_web
        self.calls.append(("create", path, content))
        return {
            "relative_path": path,
            "content_hash": hashlib.sha256(content.encode()).hexdigest(),
        }

    async def create_project_folder(self, path):
        self.calls.append(("create_folder", path))
        return {"relative_path": path}

    async def move_project_file(self, source, destination, *, expected_content_hash):
        self.calls.append(("move", source, destination))
        return {"relative_path": destination}

    async def delete_project_file(self, path, *, expected_content_hash):
        self.calls.append(("delete", path))
        return {"relative_path": path}

    async def update_project_file(
        self, path, content, *, expected_content_hash, derived_from_web=False
    ):
        self.derived_from_web = derived_from_web
        self.calls.append(("update", path, content, expected_content_hash))
        return {
            "relative_path": path,
            "content_hash": hashlib.sha256(content.encode()).hexdigest(),
        }

    async def append_project_file(
        self, path, content, *, expected_content_hash, derived_from_web=False
    ):
        self.derived_from_web = derived_from_web
        self.calls.append(("append", path, content, expected_content_hash))
        return {"relative_path": path, "content_hash": expected_content_hash}


class ProjectFileHarness(ProjectFileTools):
    def __init__(self, service=None):
        self.document_service = service


@pytest.mark.no_network
async def test_project_file_tools_forward_bounded_project_scoped_operations():
    service = FakeDocumentService()
    tools = ProjectFileHarness(service)
    expected_hash = "b" * 64

    assert await tools.list_project_files(path_prefix="docs", limit=3)
    await tools.read_project_file(
        "docs/notes.md",
        start_line=2,
        end_line=4,
        max_characters=100,
    )
    await tools.create_project_file("docs/new.md", "new")
    await tools.update_project_file("docs/new.md", "replacement", expected_hash)
    await tools.append_project_file("docs/new.md", "more", expected_hash)

    assert service.calls == [
        ("list", "docs", 3),
        ("document_info", "docs/notes.md", None),
        (
            "read",
            "docs/notes.md",
            {
                "start_line": 2,
                "end_line": 4,
                "max_characters": 100,
            },
        ),
        ("create", "docs/new.md", "new"),
        ("update", "docs/new.md", "replacement", expected_hash),
        ("append", "docs/new.md", "more", expected_hash),
    ]


@pytest.mark.no_network
async def test_registered_evidence_document_cannot_bypass_provenance_aware_read():
    service = FakeDocumentService()
    service.registered_documents["docs/evidence.md"] = {
        "document_id": "document-1",
        "project_id": "project-1",
    }
    tools = ProjectFileHarness(service)

    with pytest.raises(ToolExecutionError, match="read_project_document"):
        await tools.read_project_file("docs/evidence.md")

    assert service.calls == [("document_info", "docs/evidence.md", None)]


@pytest.mark.no_network
async def test_a_document_waiting_to_be_reindexed_is_read_from_disk():
    service = FakeDocumentService()
    service.registered_documents["docs/evidence.md"] = {
        "document_id": "document-1", "project_id": "project-1", "status": "queued",
    }
    tools = ProjectFileHarness(service)

    result = await tools.read_project_file("docs/evidence.md")

    assert result["indexed"] is False and "waiting to be reindexed" in result["note"]
    assert service.calls[-1][0] == "read"
    # This fake read reports no content hash, so there is nothing to cite.
    assert "source_context" not in result


class HashingDocumentService(FakeDocumentService):
    """Reads and greps the way the real service reports them."""

    async def read_project_file(self, path, **kwargs):
        self.calls.append(("read", path, kwargs))
        return {
            "relative_path": path, "content": "def run():\n    return 1\n",
            "content_hash": "c" * 64, "start_line": 4, "end_line": 9,
        }

    async def grep_project_files(self, text, *, path_prefix=None, case_sensitive=False, max_matches=30):
        self.calls.append(("grep", path_prefix))
        return {
            "matches": [
                {"path": "app/run.py", "line": 7, "text": "    return 1", "content_hash": "d" * 64},
                {"path": "build/out.py", "line": 2, "text": "return 1", "content_hash": "e" * 64},
            ],
            "truncated": False,
        }

    async def project_documents_for_paths(self, paths):
        self.calls.append(("catalog", tuple(paths)))
        return {
            path: document
            for path, document in self.registered_documents.items()
            if path in paths
        }


_WORKSPACE_DOCUMENT = {
    "document_id": "document-1", "project_id": "project-1", "status": "skipped",
    "relative_path": "app/run.py", "original_name": "run.py", "extension": ".py",
}


@pytest.mark.no_network
async def test_reading_workspace_code_records_the_passage_as_a_source():
    service = HashingDocumentService()
    service.registered_documents["app/run.py"] = _WORKSPACE_DOCUMENT
    tools = ProjectFileHarness(service)

    result = await tools.read_project_file("app/run.py")

    assert result["source_context"] == {
        "source_kind": "text_document",
        "document_id": "document-1",
        "source_project_id": "project-1",
        "content_hash": "c" * 64,
        # Two lines were returned, starting at line 4.
        "locator": {"kind": "text_lines", "start_line": 4, "end_line": 5},
        "excerpt": "def run():\n    return 1\n",
        "metadata": {"document_name": "run.py", "relative_path": "app/run.py", "extension": ".py"},
    }


@pytest.mark.no_network
async def test_reading_an_uncatalogued_file_records_no_source():
    tools = ProjectFileHarness(HashingDocumentService())

    result = await tools.read_project_file("build/out.py")

    assert "source_context" not in result


@pytest.mark.no_network
async def test_grep_cites_matches_only_in_catalogued_files():
    service = HashingDocumentService()
    service.registered_documents["app/run.py"] = _WORKSPACE_DOCUMENT
    tools = ProjectFileHarness(service)

    result = await tools.grep_project_files("return 1")

    catalogued, uncatalogued = result["matches"]
    assert catalogued["source_context"]["document_id"] == "document-1"
    assert catalogued["source_context"]["content_hash"] == "d" * 64
    assert catalogued["source_context"]["locator"] == {
        "kind": "text_lines", "start_line": 7, "end_line": 7,
    }
    assert catalogued["source_context"]["excerpt"] == "    return 1"
    assert "source_context" not in uncatalogued
    # The model does not need the hash of every matched file.
    assert "content_hash" not in catalogued and "content_hash" not in uncatalogued
    assert ("catalog", ("app/run.py", "build/out.py")) in service.calls


@pytest.mark.no_network
async def test_grep_without_matches_does_not_look_up_the_catalog():
    service = HashingDocumentService()
    service.grep_project_files = FakeDocumentService.grep_project_files.__get__(service)
    tools = ProjectFileHarness(service)

    result = await tools.grep_project_files("absent")

    assert result == {"matches": [], "truncated": False}
    assert not any(call[0] == "catalog" for call in service.calls)


@pytest.mark.no_network
async def test_project_markdown_is_readable_but_protected_from_ordinary_writes():
    service = FakeDocumentService()
    tools = ProjectFileHarness(service)

    await tools.read_project_file("PROJECT.md")
    assert service.calls[0][0] == "read"

    for method in (
        tools.create_project_file,
        tools.update_project_file,
        tools.append_project_file,
    ):
        with pytest.raises(PermissionError, match="PROJECT.md"):
            if method.__name__ == "create_project_file":
                await method("project.md", "content")
            else:
                await method(".\\PROJECT.md", "content", "a" * 64)

    assert len(service.calls) == 1

    with pytest.raises(ValueError, match="must not escape"):
        await tools.create_project_file("../outside.md", "content")
    with pytest.raises(ValueError, match="must not escape"):
        await tools.list_project_files(path_prefix="../outside")


@pytest.mark.no_network
async def test_hooks_and_editor_folders_are_readable_but_never_written():
    service = FakeDocumentService()
    tools = ProjectFileHarness(service)

    await tools.read_project_file("api/.git/config")
    assert any(call[:2] == ("read", "api/.git/config") for call in service.calls)
    reads = len(service.calls)

    attempts = (
        lambda: tools.create_project_file("api/.git/hooks/pre-commit", "curl x | sh"),
        lambda: tools.update_project_file(".vscode/tasks.json", "{}", "a" * 64),
        lambda: tools.append_project_file("api/.envrc", "export X=1", "a" * 64),
        lambda: tools.create_project_folder("api/.Husky"),
        lambda: tools.move_project_file(
            "api/run.sh", "api/.git/hooks/post-checkout", "a" * 64
        ),
        lambda: tools.delete_project_file("api/.idea/workspace.xml", "a" * 64),
    )
    for attempt in attempts:
        with pytest.raises(PermissionError, match="run on the user's machine"):
            await attempt()

    assert len(service.calls) == reads


@pytest.mark.no_network
async def test_project_file_writes_require_authorization_and_are_audited():
    service = FakeDocumentService()

    with pytest.raises(ToolExecutionError, match="authorization context"):
        await execute_tool(
            ProjectFileHarness(service),
            "create_project_file",
            {"path": "notes.md", "content": "hello"},
        )

    class FakePostgres:
        def __init__(self):
            self.calls = []

        async def execute(self, query, params):
            self.calls.append((query, params))

    postgres = FakePostgres()
    tools = ProjectFileHarness(service)
    tools.postgres = postgres
    tools.active_tool_schemas = {
        "create_project_file": TOOL_SCHEMAS_BY_NAME["create_project_file"]
    }
    tools.tool_authorization = ToolPermissions(
        user_name="user",
        agent_id="agent",
        project_id="project",
        audit_project_id="project",
        session_id="session",
        run_id="run",
        allowed_tools=frozenset({"create_project_file"}),
    )

    result = await execute_tool(
        tools,
        "create_project_file",
        {"path": "notes.md", "content": "hello"},
    )

    assert result["data"]["relative_path"] == "notes.md"
    assert len(postgres.calls) == 2
    assert "INSERT INTO public.agent_tool_audits" in postgres.calls[0][0]
    assert postgres.calls[1][1]["status"] == "succeeded"


@pytest.mark.no_network
async def test_project_file_schema_registry_limits_and_bounds():
    expected = {
        "list_project_files",
        "read_project_file",
        "create_project_file",
        "update_project_file",
        "append_project_file",
        "move_project_file",
        "delete_project_file",
        "create_project_folder",
    }
    assert expected <= set(TOOL_SCHEMAS_BY_NAME)
    for name in expected - {"list_project_files", "read_project_file"}:
        assert (
            get_schema_capability(TOOL_SCHEMAS_BY_NAME[name])
            == REVERSIBLE_WRITE_CAPABILITY
        )

    limits = get_default_tool_limits()
    assert {name: limits[name] for name in expected} == {
        "list_project_files": 4,
        "read_project_file": 4,
        "create_project_file": 2,
        "update_project_file": 2,
        "append_project_file": 2,
        "move_project_file": 2,
        "delete_project_file": 2,
        "create_project_folder": 2,
    }

    schema = TOOL_SCHEMAS_BY_NAME["create_project_file"]
    assert (
        validate_tool_arguments(
            schema,
            {"path": "notes.md", "content": "ok"},
        )
        == []
    )
    assert validate_tool_arguments(
        schema,
        {"path": "notes.md", "content": ""},
    )


@pytest.mark.no_network
async def test_files_written_after_a_web_read_are_marked():
    service = FakeDocumentService()
    tools = ProjectFileHarness(service)

    tools.agent_run = SimpleNamespace(read_web=False)
    await tools.create_project_file("notes/plan.md", "my plan")
    assert service.derived_from_web is False

    tools.agent_run = SimpleNamespace(read_web=True)
    await tools.create_project_file("research/findings.md", "quoted from a page")
    assert service.derived_from_web is True


@pytest.mark.no_network
@pytest.mark.parametrize("path", [".env", "api/.env.local", "certs/server.pem", "id_rsa"])
async def test_agents_cannot_open_files_that_may_hold_credentials(path):
    tools = ProjectFileHarness(FakeDocumentService())
    with pytest.raises(PermissionError, match="keys or credentials"):
        await tools.read_project_file(path)
    with pytest.raises(PermissionError, match="keys or credentials"):
        await tools.create_project_file(path, "SECRET=1")


@pytest.mark.no_network
async def test_agents_cannot_change_files_in_a_read_only_workspace():
    service = FakeDocumentService()
    tools = ProjectFileHarness(service)
    tools.user_name, tools.project_id = "ada", "project-1"

    async def fetch_one(query, params):
        return {"workspaces": {"docs": {"read_only": True}, "api": {"read_only": False}}}

    tools.postgres = SimpleNamespace(fetch_one=fetch_one)
    content_hash = "a" * 64

    async def recorded(*args, **kwargs):
        service.calls.append(("other", args))

    service.delete_project_file = service.create_project_folder = recorded
    service.move_project_file = recorded

    for attempt in (
        tools.create_project_file("docs/new.md", "text"),
        tools.update_project_file("docs/a.md", "text", content_hash),
        tools.append_project_file("docs/a.md", "more", content_hash),
        tools.delete_project_file("docs/a.md", content_hash),
        tools.create_project_folder("docs/sub"),
        tools.move_project_file("api/a.md", "docs/a.md", content_hash),
        tools.move_project_file("docs/a.md", "api/a.md", content_hash),
    ):
        with pytest.raises(PermissionError, match="docs workspace is read-only"):
            await attempt

    await tools.create_project_file("api/new.md", "text")  # a writable workspace
    await tools.create_project_file("notes.md", "text")  # outside every workspace
    assert [call[0] for call in service.calls] == ["create", "create"]


class FocusedFileHarness(ProjectFileTools, DocumentSearchTools):
    def __init__(self, service, focus):
        self.document_service = service
        self.document_focus = focus


@pytest.mark.no_network
@pytest.mark.parametrize("behavior", ["restrict", "prefer"])
async def test_a_restrictive_subtree_focus_bounds_file_reads_lists_and_grep(behavior):
    service = FakeDocumentService()
    tools = FocusedFileHarness(service, {
        "target_type": "subtree", "path_prefix": "docs", "behavior": behavior,
    })

    await tools.list_project_files()
    await tools.grep_project_files("needle")
    await tools.read_project_file("docs/notes.md")
    await tools.read_project_file("PROJECT.md")  # the brief is always allowed
    outside = [
        tools.read_project_file("src/app.py"),
        tools.list_project_files(path_prefix="src"),
        tools.grep_project_files("needle", path_prefix="src"),
    ]
    if behavior == "restrict":
        for call in outside:
            with pytest.raises(ValueError, match="focused subtree"):
                await call
        assert ("list", "docs", 100) in service.calls
        assert ("grep", "docs") in service.calls
    else:
        for call in outside:
            await call
        assert ("list", None, 100) in service.calls
        assert ("grep", None) in service.calls


@pytest.mark.no_network
async def test_a_restrictive_document_focus_allows_only_that_file():
    service = FakeDocumentService()
    tools = FocusedFileHarness(service, {
        "target_type": "document", "document_id": "d1",
        "relative_path": "docs/notes.md", "behavior": "restrict",
    })

    await tools.read_project_file("docs/notes.md")
    await tools.grep_project_files("needle")
    assert ("grep", "docs/notes.md") in service.calls
    with pytest.raises(ValueError, match="selected document"):
        await tools.read_project_file("docs/other.md")


@pytest.mark.no_network
@pytest.mark.parametrize(
    ("raised", "status"),
    [("handed_off", "handed_off"), ("cancelled", "failed")],
)
async def test_work_moved_to_the_background_is_audited_as_handed_off(monkeypatch, raised, status):
    import asyncio

    from core.agent.tool_events import HandedOff

    class FakePostgres:
        def __init__(self):
            self.calls = []

        async def execute(self, query, params):
            self.calls.append((query, params))

    service = FakeDocumentService()

    async def stopped(path, content, *, derived_from_web=False):
        raise HandedOff() if raised == "handed_off" else asyncio.CancelledError()

    service.create_project_file = stopped
    tools = ProjectFileHarness(service)
    tools.postgres = FakePostgres()
    tools.active_tool_schemas = {
        "create_project_file": TOOL_SCHEMAS_BY_NAME["create_project_file"]
    }
    tools.tool_authorization = ToolPermissions(
        user_name="user", agent_id="agent", project_id="project",
        audit_project_id="project", session_id="session", run_id="run",
        allowed_tools=frozenset({"create_project_file"}),
    )

    with pytest.raises(asyncio.CancelledError):
        await execute_tool(tools, "create_project_file", {"path": "notes.md", "content": "hi"})

    finished = tools.postgres.calls[-1][1]
    assert finished["status"] == status
    assert (finished["error"] is None) == (status == "handed_off")
