import pytest

from common.exceptions import ToolExecutionError
from common.schema.agent.tool_names import research_run_blocked_tool_names
from core.agent.tools.commands import WorkspaceCommandTools


class FakeSandbox:
    def __init__(self):
        self.calls = []

    async def start_service(self, project_id, workspace, name, command, *, cwd, visible_paths):
        self.calls.append(("start", project_id, workspace, name, command, cwd, visible_paths))
        return {"name": name, "status": "running"}

    async def list_services(self, project_id):
        self.calls.append(("list", project_id))
        return [{"name": "db", "status": "running"}]

    async def stop_service(self, project_id, name):
        self.calls.append(("stop", project_id, name))
        return {"name": name, "stopped": True}


class Tools(WorkspaceCommandTools):
    def __init__(self, sandbox, focus=None):
        self.sandbox = sandbox
        self.project_id = "p1"
        self.document_focus = focus or {}

    def _focus_is_restrictive(self):
        return bool(self.document_focus)


@pytest.mark.no_network
async def test_service_tools_call_the_project_sandbox():
    sandbox = FakeSandbox()
    tools = Tools(sandbox, focus={"target_type": "folder", "path_prefix": "api/src/"})

    assert await tools.start_service("db", "api", "redis-server", cwd="src") == {
        "name": "db", "status": "running",
    }
    assert await tools.list_services() == {"services": [{"name": "db", "status": "running"}]}
    assert await tools.stop_service("db") == {"name": "db", "stopped": True}
    assert sandbox.calls == [
        ("start", "p1", "api", "db", "redis-server", "src", ["api/src"]),
        ("list", "p1"),
        ("stop", "p1", "db"),
    ]


@pytest.mark.no_network
async def test_service_tools_need_a_sandbox_and_research_cannot_start_services():
    tools = Tools(None)
    for call in (
        tools.start_service("db", "api", "true"), tools.list_services(), tools.stop_service("db"),
    ):
        with pytest.raises(ToolExecutionError, match="unavailable"):
            await call

    blocked = research_run_blocked_tool_names()
    assert {"start_service", "stop_service"} <= blocked and "list_services" not in blocked
