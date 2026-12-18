import asyncio
import json

import pytest

from common.schema.document import dump_document_focus
from core.session.session_manager import SessionManager
from tests.fixtures.factories import make_project_state
from tests.fixtures.fakes import FakeProjectManager, FakeResources, FakeSession


class RecordingSessionRuntimeFactory:
    def __init__(self, *, failure: Exception | None = None):
        self.calls: list[dict] = []
        self.failure = failure

    async def create(self, project_state, **kwargs):
        self.calls.append({"project_state": project_state, **kwargs})
        if self.failure is not None:
            raise self.failure
        context = FakeSession(
            session_id=kwargs["session_id"],
            project_id=getattr(project_state, "project_id", "project-1"),
        )
        context.model = kwargs["model"]
        context.agent_id = kwargs["agent_id"]
        context.enabled_tools = kwargs["enabled_tools"]
        context.document_focus = kwargs.get("document_focus")
        return context


async def test_manager_builds_runtime_with_shared_document_service():
    resources = FakeResources()
    manager = SessionManager(resources, "ada", FakeProjectManager())
    project = make_project_state()
    settings = dict(session_id="session-1", model=None, agent_id=None, enabled_tools=None)
    with pytest.raises(RuntimeError, match="semantic job"):
        await manager._build_runtime(project, **settings)
    project.project_semantic_processor = object()
    runtime = await manager._build_runtime(project, **settings)
    assert runtime.document_service is project.document_service
    assert runtime.project is project


@pytest.fixture
def session_manager(monkeypatch):
    resources = FakeResources()
    project_manager = FakeProjectManager()
    manager = SessionManager(
        resources=resources,
        user_name="ada",
        project_manager=project_manager,
    )
    factory = RecordingSessionRuntimeFactory()
    monkeypatch.setattr(manager, "_build_runtime", factory.create)
    return manager, resources, project_manager, factory


@pytest.mark.runtime
@pytest.mark.no_network
async def test_create_session_requires_project_id_without_side_effects(
    session_manager,
):
    manager, _, project_manager, _ = session_manager

    with pytest.raises(ValueError, match="requires a project_id"):
        await manager.create_session(project_id="")

    assert project_manager.acquire_calls == []
    assert manager._active_sessions == {}


@pytest.mark.runtime
@pytest.mark.no_network
@pytest.mark.parametrize("operation", ["deactivate", "shutdown"])
async def test_failed_session_shutdown_retains_runtime_and_lease_for_retry(
    session_manager, operation
):
    manager, _, projects, _ = session_manager
    context = await manager.create_session(project_id="project-1")
    attempts = 0

    async def shutdown():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("cleanup failed")

    context.shutdown = shutdown

    async def stop():
        if operation == "shutdown":
            await manager.shutdown()
        else:
            await manager.deactivate_runtime_session(context.session_id)

    with pytest.raises(RuntimeError):
        await stop()
    assert manager._active_sessions[context.session_id] is context
    assert projects.release_calls == []
    if operation == "shutdown":
        with pytest.raises(RuntimeError):
            await manager.get_or_resume_session(context.session_id)
        await stop()
        assert context.session_id not in manager._active_sessions
    else:
        # Resuming finishes the interrupted unload, then loads a fresh
        # runtime, instead of refusing the session until a restart.
        resumed = await manager.get_or_resume_session(context.session_id)
        assert resumed is not context
        assert manager._active_sessions[context.session_id] is resumed
    assert projects.release_calls[0] == ("project-1", context.session_id)
    assert attempts == 2


@pytest.mark.runtime
@pytest.mark.no_network
async def test_cancelled_create_finishes_bootstrap_and_releases_its_lease(
    session_manager, monkeypatch
):
    manager, resources, projects, factory = session_manager
    entered, finish = asyncio.Event(), asyncio.Event()
    original = factory.create

    async def delayed(*args, **kwargs):
        entered.set()
        await finish.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(manager, "_build_runtime", delayed)
    task = asyncio.create_task(manager.create_session(project_id="project-1"))
    await entered.wait()
    task.cancel()
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    session_id = projects.acquire_calls[0][1]
    assert projects.release_calls == [("project-1", session_id)]
    assert session_id not in resources.postgres.sessions
    assert manager._active_sessions == {}
    assert manager._bootstrap_cleanup == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_create_session_persists_metadata_then_bootstraps_runtime(
    session_manager,
):
    manager, resources, project_manager, factory = session_manager

    context = await manager.create_session(
        project_id="project-1",
        model="test-model",
        agent_id="agent-1",
        enabled_tools=[],
    )

    persisted = resources.postgres.sessions[context.session_id]
    assert persisted["project_id"] == "project-1"
    assert persisted["model"] == "test-model"
    assert persisted["agent_id"] == "agent-1"
    assert persisted["enabled_tools"] == []
    assert persisted["status"] == "open"
    assert project_manager.acquire_calls == [("project-1", context.session_id)]
    assert factory.calls[0]["enabled_tools"] == []
    assert manager._active_sessions[context.session_id] is context


@pytest.mark.runtime
@pytest.mark.no_network
async def test_create_failure_hard_deletes_durable_row_and_releases_exact_lease(
    monkeypatch,
    session_manager,
):
    manager, resources, project_manager, _ = session_manager
    factory = RecordingSessionRuntimeFactory(failure=RuntimeError("startup failed"))
    monkeypatch.setattr(manager, "_build_runtime", factory.create)

    with pytest.raises(RuntimeError, match="startup failed"):
        await manager.create_session(project_id="project-1")

    session_id = project_manager.acquire_calls[0][1]
    assert session_id not in resources.postgres.sessions
    assert project_manager.release_calls == [("project-1", session_id)]
    assert manager._active_sessions == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_persistence_failure_never_acquires_a_project_lease(
    monkeypatch,
    session_manager,
):
    manager, resources, project_manager, _ = session_manager

    async def unavailable(*_args, **_kwargs):
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(resources.postgres, "execute", unavailable)

    with pytest.raises(RuntimeError, match="database unavailable"):
        await manager.create_session(project_id="project-1")

    assert project_manager.acquire_calls == []
    assert project_manager.release_calls == []


@pytest.mark.runtime
@pytest.mark.no_network
async def test_resume_reconstructs_all_durable_session_configuration(
    session_manager,
):
    manager, resources, project_manager, factory = session_manager
    focus = {
        "mode": "pinned",
        "behavior": "prefer",
        "target_type": "subtree",
        "path_prefix": "folder-1",
        "created_at": "2026-08-20T12:00:00+00:00",
    }
    resources.postgres.sessions["session-1"] = {
        "session_id": "session-1",
        "user_name": "ada",
        "project_id": "project-1",
        "model": "resume-model",
        "agent_id": "agent-1",
        "enabled_tools": json.dumps([]),
        "document_focus": json.dumps(focus),
        "status": "open",
    }

    context = await manager.get_or_resume_session("session-1")

    assert context is manager._active_sessions["session-1"]
    assert project_manager.acquire_calls == [("project-1", "session-1")]
    assert factory.calls[0]["model"] == "resume-model"
    assert factory.calls[0]["agent_id"] == "agent-1"
    assert factory.calls[0]["enabled_tools"] == []
    assert dump_document_focus(factory.calls[0]["document_focus"]) == focus


@pytest.mark.runtime
@pytest.mark.no_network
async def test_document_focus_read_is_durable_and_excludes_deleted_sessions(
    session_manager,
):
    manager, resources, _, _ = session_manager
    focus = {
        "mode": "pinned",
        "behavior": "prefer",
        "target_type": "document",
        "document_id": "document-1",
        "relative_path": "docs/notes.md",
        "created_at": "2026-08-20T12:00:00+00:00",
    }
    resources.postgres.sessions["session-1"] = {
        "session_id": "session-1",
        "user_name": "ada",
        "project_id": "project-1",
        "document_focus": json.dumps(focus),
        "status": "open",
    }

    assert await manager.get_document_focus("session-1") == focus
    assert manager._active_sessions == {}

    resources.postgres.sessions["session-1"]["status"] = "deleted"
    with pytest.raises(FileNotFoundError, match="Session not found"):
        await manager.get_document_focus("session-1")


@pytest.mark.runtime
@pytest.mark.no_network
async def test_resume_failure_releases_the_exact_acquired_lease(
    monkeypatch,
    session_manager,
):
    manager, resources, project_manager, _ = session_manager
    resources.postgres.sessions["session-1"] = {
        "session_id": "session-1",
        "user_name": "ada",
        "project_id": "project-1",
        "model": "resume-model",
        "status": "open",
    }
    factory = RecordingSessionRuntimeFactory(failure=RuntimeError("resume failed"))
    monkeypatch.setattr(manager, "_build_runtime", factory.create)

    with pytest.raises(RuntimeError, match="resume failed"):
        await manager.get_or_resume_session("session-1")

    assert project_manager.release_calls == [("project-1", "session-1")]
    assert manager._active_sessions == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_deleted_or_missing_durable_sessions_do_not_resume(session_manager):
    manager, resources, project_manager, factory = session_manager
    resources.postgres.sessions["deleted"] = {
        "session_id": "deleted",
        "user_name": "ada",
        "project_id": "project-1",
        "status": "deleted",
    }

    assert await manager.get_or_resume_session("missing") is None
    assert await manager.get_or_resume_session("deleted") is None
    assert project_manager.acquire_calls == []
    assert factory.calls == []


@pytest.mark.runtime
@pytest.mark.no_network
async def test_shutdown_cannot_publish_a_runtime_after_a_delayed_resume(
    monkeypatch,
    session_manager,
):
    manager, resources, _, _ = session_manager
    resources.postgres.sessions["session-1"] = {
        "session_id": "session-1",
        "user_name": "ada",
        "project_id": "project-1",
        "status": "open",
    }
    bootstrapping = asyncio.Event()
    release_bootstrap = asyncio.Event()

    class DelayedFactory(RecordingSessionRuntimeFactory):
        async def create(self, project_state, **kwargs):
            bootstrapping.set()
            await release_bootstrap.wait()
            return await super().create(project_state, **kwargs)

    factory = DelayedFactory()
    monkeypatch.setattr(manager, "_build_runtime", factory.create)

    resume = asyncio.create_task(manager.get_or_resume_session("session-1"))
    await bootstrapping.wait()
    shutdown = asyncio.create_task(manager.shutdown())
    await asyncio.sleep(0)
    assert not shutdown.done()

    release_bootstrap.set()
    context = await resume
    await shutdown

    assert context.shutdown_count == 1
    assert manager._active_sessions == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_deactivate_releases_exact_session_lease(session_manager):
    manager, _, project_manager, _ = session_manager
    context = FakeSession(session_id="session-1", project_id="project-1")
    manager._active_sessions["session-1"] = context

    assert await manager.deactivate_runtime_session("session-1") is True

    assert context.shutdown_count == 1
    assert project_manager.release_calls == [("project-1", "session-1")]
    assert manager._active_sessions == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_delete_returns_after_durable_delete(
    monkeypatch,
    session_manager,
):
    manager, _, _, _ = session_manager
    calls = []

    async def delete_session(**kwargs):
        calls.append(kwargs)

    monkeypatch.setattr(
        manager._session_deletion_writer, "delete_session", delete_session
    )
    assert await manager.delete_session("session-1") is None

    assert calls == [{"user_name": "ada", "session_id": "session-1"}]


@pytest.mark.runtime
@pytest.mark.no_network
async def test_failed_durable_delete_leaves_no_runtime_published(
    monkeypatch,
    session_manager,
):
    manager, _, _, _ = session_manager

    async def unavailable(**_kwargs):
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(manager._session_deletion_writer, "delete_session", unavailable)

    with pytest.raises(RuntimeError, match="database unavailable"):
        await manager.delete_session("session-1")

    assert manager._active_sessions == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_history_is_postgres_only(session_manager):
    manager, _, _, _ = session_manager

    assert await manager.get_session_history_readonly("session-1") == []


@pytest.mark.runtime
@pytest.mark.no_network
async def test_idle_chats_of_a_project_unload_so_it_can_be_archived(session_manager):
    manager, _, projects, _ = session_manager
    idle = await manager.create_session(project_id="project-1")
    busy = await manager.create_session(project_id="project-1")
    other = await manager.create_session(project_id="project-2")
    other.project_id = "project-2"  # the fake factory puts every chat in project-1
    busy.idle = False

    assert await manager.unload_idle_sessions("project-1") == 1

    assert set(manager._active_sessions) == {busy.session_id, other.session_id}
    assert idle.shutdown_count == 1
    assert ("project-1", idle.session_id) in projects.release_calls


@pytest.mark.runtime
@pytest.mark.no_network
async def test_a_new_chat_first_finishes_a_failed_unload_in_its_project(session_manager):
    manager, _, projects, _ = session_manager
    stuck = await manager.create_session(project_id="project-1")
    attempts = 0

    async def shutdown():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("cleanup failed")

    stuck.shutdown = shutdown
    with pytest.raises(RuntimeError):
        await manager.deactivate_runtime_session(stuck.session_id)
    assert projects.release_calls == []

    fresh = await manager.create_session(project_id="project-1")

    # The half-stopped runtime was released before the new chat took a lease.
    assert attempts == 2
    assert projects.release_calls == [("project-1", stuck.session_id)]
    assert projects.acquire_calls[-1] == ("project-1", fresh.session_id)
    assert set(manager._active_sessions) == {fresh.session_id}
