import pytest

from common.schema.settings import ContainerRuntimeSettings, WorkspaceCommandSettings
from core.sandbox import services
from core.sandbox.manager import SandboxManager
from infrastructure.container_runtime import ContainerRuntimeError


class FakeProjects:
    async def get_project(self, project_id):
        return {"id": project_id, "status": "active", "workspaces": {"api": {"read_only": False}}}


class FakeRuntime:
    """Containers in memory; a service 'exits' at once when told to."""

    rootless = True

    def __init__(self):
        self.containers = {}  # name -> container
        self.stopped, self.removed = [], []
        self.exit_at_once = set()
        self.fail_start = False
        self.fail_logs = False

    def _find(self, key):
        for name, container in self.containers.items():
            if key in (name, container["Id"]):
                return container
        raise ContainerRuntimeError("not found", 404)

    async def image_exists(self, ref):
        return True

    async def inspect(self, key):
        container = self._find(key)
        return {
            "Id": container["Id"],
            "Config": {"Labels": container["Labels"]},
            "State": {"Running": container["running"], "ExitCode": container["exit_code"]},
        }

    async def list_containers(self, labels):
        return [
            {"Id": item["Id"], "Labels": item["Labels"], "Created": 1_700_000_000,
             "State": "running" if item["running"] else "exited"}
            for item in self.containers.values()
        ]

    async def create_container(self, name, config):
        container_id = f"id-{len(self.containers)}-{name}"
        self.containers[name] = {
            "Id": container_id, "Labels": config["Labels"], "Config": config,
            "running": False, "exit_code": 0, "name": name,
        }
        return container_id

    async def start(self, key):
        container = self._find(key)
        if self.fail_start and container["Labels"].get("knoggin.role") == "service":
            raise ContainerRuntimeError("cannot start")
        service = container["Labels"].get("knoggin.service")
        container["running"] = service not in self.exit_at_once
        container["exit_code"] = 3 if service in self.exit_at_once else 0

    async def stop(self, key, timeout=10):
        self.stopped.append(self._find(key)["name"])
        self._find(key)["running"] = False

    async def remove(self, key, force=True):
        container = self._find(key)
        self.removed.append(container["name"])
        del self.containers[container["name"]]

    async def logs(self, key, *, max_bytes):
        if self.fail_logs:
            raise ContainerRuntimeError("gone", 404)
        return f"output of {self._find(key)['name']}"

    async def inspect_volume(self, name):
        return None

    async def close(self):
        pass


@pytest.fixture
def sandbox(tmp_path):
    (tmp_path / "p1" / "api" / "web").mkdir(parents=True)
    runtime = FakeRuntime()
    manager = SandboxManager(
        user_name="alice",
        runtime_settings=ContainerRuntimeSettings(),
        command_settings=WorkspaceCommandSettings(min_free_disk_mb=0, default_profile="minimal"),
        project_manager=FakeProjects(),
        library_root=tmp_path,
    )
    manager._runtime = runtime
    manager._status = manager._result(True, "ok", "ok")
    manager.service_start_check_seconds = 0
    return manager, runtime


@pytest.mark.no_network
async def test_a_service_runs_in_its_own_container_until_stopped(sandbox):
    manager, runtime = sandbox

    started = await manager.start_service("p1", "api", "web", "npm run dev", cwd="web")

    assert started == {
        "name": "web", "status": "running", "workspace": "api", "cwd": "/workspaces/api/web",
        "command": "npm run dev", "memory_mb": 1024, "started_at": "2023-11-14T22:13:20+00:00",
        "output": "output of knoggin-svc-p1-web",
    }
    assert sorted(runtime.containers) == ["knoggin-p1", "knoggin-svc-p1-web"]

    stopped = await manager.stop_service("p1", "web")

    assert stopped["status"] == "stopped" and stopped["stopped"] is True
    assert runtime.stopped == ["knoggin-svc-p1-web"]  # asked to stop, then removed
    assert sorted(runtime.containers) == ["knoggin-p1"]  # the holder goes on idle or close
    assert await manager.list_services("p1") == []
    with pytest.raises(ValueError, match="No service named"):
        await manager.stop_service("p1", "web")


@pytest.mark.no_network
async def test_a_service_that_exits_at_once_says_so_and_can_be_restarted(sandbox):
    manager, runtime = sandbox
    runtime.exit_at_once.add("db")

    started = await manager.start_service("p1", "api", "db", "postgres")

    assert started["status"] == "exited" and started["exit_code"] == 3
    assert started["output"] == "output of knoggin-svc-p1-db"
    assert (await manager.list_services("p1"))[0]["status"] == "exited"

    runtime.exit_at_once.clear()
    restarted = await manager.start_service("p1", "api", "db", "postgres -D data")

    assert restarted["status"] == "running" and restarted["command"] == "postgres -D data"
    assert runtime.removed == ["knoggin-svc-p1-db"]  # the exited one made way

    cleared = await manager.stop_service("p1", "db")
    assert cleared["stopped"] is True


@pytest.mark.no_network
async def test_service_names_and_counts_are_limited(sandbox):
    manager, _runtime = sandbox
    with pytest.raises(ValueError, match="service name"):
        await manager.start_service("p1", "api", "Bad Name", "true")
    with pytest.raises(ValueError, match="service name"):
        await manager.stop_service("p1", "../x")
    with pytest.raises(ValueError, match="Workspace not found"):
        await manager.start_service("p1", "docs", "db", "true")
    for index in range(services.MAX_SERVICES):
        await manager.start_service("p1", "api", f"s{index}", "sleep 100")
    with pytest.raises(ValueError, match="already running"):
        await manager.start_service("p1", "api", "s0", "sleep 100")
    with pytest.raises(ValueError, match="at most 5 services"):
        await manager.start_service("p1", "api", "extra", "sleep 100")


@pytest.mark.no_network
@pytest.mark.parametrize(
    ("workspace", "command", "cwd", "message"),
    [
        ("api", "  ", ".", "command must be non-empty"),
        ("../api", "ls", ".", "workspace must name"),
        ("api", "ls", "", "cwd must be a bounded path"),
        ("api", "ls", "/etc", "cwd must stay inside"),
        ("api", "ls", "missing", "existing directory"),
    ],
)
async def test_service_arguments_are_checked(sandbox, workspace, command, cwd, message):
    manager, runtime = sandbox
    with pytest.raises(ValueError, match=message):
        await manager.start_service("p1", workspace, "db", command, cwd=cwd)
    assert "knoggin-svc-p1-db" not in runtime.containers


@pytest.mark.no_network
async def test_a_service_that_cannot_start_is_removed(sandbox):
    manager, runtime = sandbox
    runtime.fail_start = True
    with pytest.raises(ContainerRuntimeError, match="cannot start"):
        await manager.start_service("p1", "api", "db", "true")
    assert "knoggin-svc-p1-db" not in runtime.containers


@pytest.mark.no_network
async def test_a_deleted_project_gets_no_service(sandbox, monkeypatch):
    manager, runtime = sandbox

    async def deleted(project_id):
        return {"id": project_id, "status": "deleted", "workspaces": {"api": {"read_only": False}}}

    monkeypatch.setattr(manager.project_manager, "get_project", deleted)
    with pytest.raises(ValueError, match="Project not found"):
        await manager.start_service("p1", "api", "db", "true")
    assert runtime.containers == {}


@pytest.mark.no_network
async def test_missing_logs_and_details_do_not_break_the_listing(sandbox, monkeypatch):
    manager, runtime = sandbox
    runtime.exit_at_once.add("db")
    await manager.start_service("p1", "api", "db", "postgres")
    runtime.fail_logs = True

    async def gone(key):
        raise ContainerRuntimeError("gone", 404)

    monkeypatch.setattr(runtime, "inspect", gone)

    [service] = await manager.list_services("p1")
    assert service["output"] == "" and "exit_code" not in service


@pytest.mark.no_network
async def test_temporary_storage_is_kept_while_a_service_runs(sandbox, tmp_path):
    manager, runtime = sandbox
    temporary = tmp_path / "p1" / ".sandbox" / "tmp"
    await manager.start_service("p1", "api", "db", "postgres")
    (temporary / "db.sock").write_text("")

    await manager._clear_temporary_storage("p1")
    assert (temporary / "db.sock").exists()

    await manager.stop_services("p1")
    assert runtime.containers == {}
    await manager._clear_temporary_storage("p1")
    assert not (temporary / "db.sock").exists()


@pytest.mark.no_network
async def test_a_stop_that_fails_still_removes_the_service(sandbox, monkeypatch):
    manager, runtime = sandbox
    await manager.start_service("p1", "api", "db", "postgres")

    async def refuse(key, timeout=10):
        raise ContainerRuntimeError("timeout")

    monkeypatch.setattr(runtime, "stop", refuse)

    await manager.stop_service("p1", "db")
    assert "knoggin-svc-p1-db" not in runtime.containers


@pytest.mark.no_network
async def test_without_a_runtime_there_are_no_services(tmp_path):
    manager = SandboxManager(
        user_name="alice",
        runtime_settings=ContainerRuntimeSettings(),
        command_settings=WorkspaceCommandSettings(),
        project_manager=FakeProjects(),
        library_root=tmp_path,
    )
    assert await manager.list_services("p1") == []
    assert await manager._has_running_services("p1") is False
    await manager.stop_services("p1")
    with pytest.raises(ValueError, match="No service named"):
        await manager.stop_service("p1", "db")
    with pytest.raises(RuntimeError, match="Sandbox unavailable"):
        await manager.start_service("p1", "api", "db", "true")


@pytest.mark.no_network
async def test_shutdown_goes_on_when_containers_cannot_be_removed(sandbox, monkeypatch):
    manager, runtime = sandbox
    await manager.start_service("p1", "api", "db", "postgres")

    async def unreachable(labels):
        raise ContainerRuntimeError("runtime unavailable")

    monkeypatch.setattr(runtime, "list_containers", unreachable)

    await manager.shutdown()
    assert manager._runtime is None
