import asyncio
from types import SimpleNamespace

import pytest

from common.schema.settings import ContainerRuntimeSettings, WorkspaceCommandSettings
from core.project.project_manager import _sandbox_profile
from core.sandbox.manager import SandboxManager
from core.sandbox.profiles import SANDBOX_PROFILES, profile_image


class FakeRuntime:
    def __init__(self, existing=()):
        self.existing = set(existing)
        self.pulled, self.built = [], []
        self.release = asyncio.Event()
        self.release.set()
        self.fail = None

    async def image_exists(self, ref):
        return ref in self.existing

    async def pull(self, ref):
        self.pulled.append(ref)
        self.existing.add(ref)

    async def build_image(self, tag, dockerfile):
        self.built.append(tag)
        await self.release.wait()
        if self.fail:
            raise self.fail
        self.existing.add(tag)


def _manager(tmp_path, runtime, **settings):
    manager = SandboxManager(
        user_name="alice",
        runtime_settings=ContainerRuntimeSettings(),
        command_settings=WorkspaceCommandSettings(**settings),
        project_manager=None,
        library_root=tmp_path,
    )
    manager._runtime = runtime
    return manager


@pytest.mark.no_network
def test_built_profiles_are_tagged_by_their_dockerfile():
    minimal = WorkspaceCommandSettings().default_image
    assert profile_image("minimal", minimal) == (minimal, None)
    tags = {profile_image(name, minimal)[0] for name in SANDBOX_PROFILES if name != "minimal"}
    assert len(tags) == 3 and all(tag.startswith("knoggin-sandbox-") for tag in tags)
    full_ref, full_dockerfile = profile_image("full", minimal)
    assert "git" in full_dockerfile and "nodejs" in full_dockerfile and "duckdb" in full_dockerfile
    assert "build-essential" in profile_image("cpp", minimal)[1]
    with pytest.raises(ValueError, match="Unknown sandbox profile"):
        profile_image("rust", minimal)
    assert _sandbox_profile(None) is None and _sandbox_profile("go") == "go"
    with pytest.raises(ValueError, match="choose one of"):
        _sandbox_profile("rust")


@pytest.mark.no_network
async def test_a_project_profile_wins_over_the_default_and_minimal_is_pulled(tmp_path):
    runtime = FakeRuntime()
    manager = _manager(tmp_path, runtime, default_profile="full")

    ref = await manager._project_image({"sandbox_profile": "minimal"})

    assert ref == manager.command_settings.default_image
    assert runtime.pulled == [ref] and runtime.built == []


@pytest.mark.no_network
async def test_concurrent_commands_share_one_build_that_outlives_a_cancelled_caller(tmp_path):
    runtime = FakeRuntime()
    runtime.release.clear()
    manager = _manager(tmp_path, runtime)
    events = []

    first = asyncio.create_task(manager._project_image(
        {"sandbox_profile": None}, on_event=lambda kind, data: events.append(data["message"]),
    ))
    second = asyncio.create_task(manager._project_image({"sandbox_profile": "full"}))
    await asyncio.sleep(0)
    first.cancel()  # e.g. the tool call timed out; the build must not stop
    await asyncio.gather(first, return_exceptions=True)
    runtime.release.set()
    ref = await second

    assert runtime.built == [ref]  # built once
    assert ref in runtime.existing
    assert events and "Preparing the full sandbox image" in events[0]


@pytest.mark.no_network
async def test_a_failed_build_explains_itself_and_is_retried_next_time(tmp_path):
    runtime = FakeRuntime()
    runtime.fail = RuntimeError("apt-get failed")
    manager = _manager(tmp_path, runtime)

    with pytest.raises(RuntimeError, match="Could not prepare the full sandbox image: apt-get failed"):
        await manager._project_image({})

    runtime.fail = None
    await manager._project_image({})
    assert len(runtime.built) == 2


@pytest.mark.no_network
async def test_warming_skips_a_missing_or_deleted_project(tmp_path):
    runtime = FakeRuntime()
    manager = _manager(tmp_path, runtime)
    projects = {"gone": {"status": "deleted"}}

    async def get_project(project_id):
        return projects.get(project_id)

    manager.project_manager = SimpleNamespace(get_project=get_project)

    await manager._warm_project_image("missing", None)
    await manager._warm_project_image("gone", None)

    assert runtime.built == [] and runtime.pulled == []
