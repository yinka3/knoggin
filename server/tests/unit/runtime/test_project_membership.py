import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from common.exceptions import WorkspaceConflictError
from common.scoping import IDENTITY_SCOPE
from core.knowledge.documents.filesystem import ProjectFilesystemFactory
from core.project.project_manager import ProjectManager, ProjectStatus
from tests.fixtures.factories import make_domain_config


def project_row(
    project_id="project-1",
    *,
    status=ProjectStatus.ACTIVE.value,
    allowed_projects=None,
    name="Research",
):
    return {
        "project_id": project_id,
        "user_name": "ada",
        "name": name,
        "description": None,
        "status": status,
        "allowed_projects": allowed_projects,
        "session_count": 0,
        "created_at": None,
        "updated_at": None,
        "archived_at": None,
        "deleted_at": None,
        "last_activity_at": None,
    }


class RecordingPostgres:
    def __init__(self, fetch_results=None, execute_results=None):
        self.fetch_results = list(fetch_results or [])
        self.execute_results = list(execute_results or [])
        self.calls = []
        self.transaction_enters = 0
        self.transaction_exits = 0

    @asynccontextmanager
    async def transaction(self):
        self.transaction_enters += 1
        try:
            yield _RecordingCursor(self)
        finally:
            self.transaction_exits += 1

    async def fetch_all(self, query, params=None):
        self.calls.append(("fetch_all", query, params))
        return self.fetch_results.pop(0) if self.fetch_results else []

    async def execute(self, query, params=None):
        self.calls.append(("execute", query, params))
        return self.execute_results.pop(0) if self.execute_results else 1


class _RecordingCursor:
    def __init__(self, postgres):
        self.postgres = postgres

    async def execute(self, query, params=None):
        return await self.postgres.execute(query, params)


class RecordingProjectDeletionWriter:
    def __init__(self, result=None, *, pending_file_cleanup_project_ids=()):
        self.calls = []
        self.result = result or {"projects": 1}
        self.pending_file_cleanup_project_ids = set(pending_file_cleanup_project_ids)
        self.completed_file_cleanups = []

    async def delete_project(self, *, user_name, project_id):
        self.calls.append((user_name, project_id))
        self.pending_file_cleanup_project_ids.add(project_id)
        return self.result

    async def has_pending_file_cleanup(self, *, user_name, project_id):
        return project_id in self.pending_file_cleanup_project_ids

    async def list_pending_file_cleanup_project_ids(self, *, user_name):
        return sorted(self.pending_file_cleanup_project_ids)

    async def complete_file_cleanup(self, *, user_name, project_id):
        self.completed_file_cleanups.append((user_name, project_id))
        self.pending_file_cleanup_project_ids.discard(project_id)


class RecordingEntityCache:
    def __init__(self):
        self.removed = []

    def remove_entities(self, entity_ids):
        self.removed.append(entity_ids)
        return len(entity_ids)


def make_manager(postgres, *, filesystem_factory=None):
    return ProjectManager(
        resources=SimpleNamespace(postgres=postgres),
        user_name="ada",
        filesystem_factory=filesystem_factory,
    )


@pytest.mark.runtime
@pytest.mark.no_network
async def test_project_runtime_releases_its_exact_final_lease():
    manager = make_manager(RecordingPostgres())
    shutdowns = []

    async def shutdown():
        shutdowns.append("project-1")

    manager.active_projects["project-1"] = SimpleNamespace(shutdown=shutdown)
    manager._project_leases["project-1"] = {"session-1", "session-2"}
    stopped_services = []

    async def stop_services(project_id):
        stopped_services.append(project_id)

    manager.attach_sandbox_manager(SimpleNamespace(stop_services=stop_services))

    await manager.release_project_for_session("project-1", "session-1")
    assert manager._project_leases == {"project-1": {"session-2"}}
    assert shutdowns == [] and stopped_services == []

    await manager.release_project_for_session("project-1", "session-2")
    assert manager._project_leases == {}
    assert manager.active_projects == {}
    assert shutdowns == ["project-1"]
    assert stopped_services == ["project-1"]  # the last chat closed


@pytest.mark.runtime
@pytest.mark.no_network
async def test_warm_release_keeps_the_runtime_for_the_next_call_then_stops_it():
    manager = make_manager(RecordingPostgres([[project_row()]]))
    shutdowns = []
    stopped_services = []

    async def shutdown():
        shutdowns.append("project-1")

    async def stop_services(project_id):
        stopped_services.append(project_id)

    async def no_bootstrap(**_kwargs):
        raise AssertionError("a warm runtime is reused, not rebuilt")

    state = SimpleNamespace(shutdown=shutdown)
    manager.active_projects["project-1"] = state
    manager._project_leases["project-1"] = {"api-1"}
    manager.attach_sandbox_manager(SimpleNamespace(stop_services=stop_services))
    manager.project_factory.create = no_bootstrap

    await manager.release_project_for_session(
        "project-1", "api-1", keep_warm_seconds=60
    )
    # Running but unleased, so archive and delete are not refused.
    assert manager.active_projects == {"project-1": state}
    assert manager._project_leases == {} and shutdowns == []
    first_timer = manager._idle_shutdowns["project-1"]

    assert await manager.acquire_project_for_session("project-1", "api-2") is state
    await asyncio.sleep(0)
    assert first_timer.cancelled() and "project-1" not in manager._idle_shutdowns

    await manager.release_project_for_session(
        "project-1", "api-2", keep_warm_seconds=0.01
    )
    await manager._idle_shutdowns["project-1"]
    assert manager.active_projects == {} and manager._idle_shutdowns == {}
    assert shutdowns == ["project-1"]
    assert stopped_services == ["project-1"]


@pytest.mark.runtime
@pytest.mark.no_network
async def test_archive_stops_a_warm_runtime_instead_of_refusing():
    postgres = RecordingPostgres([[project_row()], [project_row(status="archived")]])
    manager = make_manager(postgres)
    shutdowns = []

    async def shutdown():
        shutdowns.append("project-1")

    manager.active_projects["project-1"] = SimpleNamespace(shutdown=shutdown)
    manager._project_leases["project-1"] = {"api-1"}
    manager.attach_sandbox_manager(
        SimpleNamespace(stop_services=lambda project_id: asyncio.sleep(0))
    )
    await manager.release_project_for_session(
        "project-1", "api-1", keep_warm_seconds=60
    )
    timer = manager._idle_shutdowns["project-1"]

    await manager.archive_project("project-1")
    await asyncio.sleep(0)
    assert timer.cancelled()
    assert shutdowns == ["project-1"]
    assert manager.active_projects == {} and manager._idle_shutdowns == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_manager_shutdown_stops_warm_runtimes_and_their_timers():
    manager = make_manager(RecordingPostgres())
    shutdowns = []

    async def shutdown():
        shutdowns.append("project-1")

    async def stop_scheduler():
        return None

    manager.maintenance_scheduler = SimpleNamespace(stop=stop_scheduler)
    manager.active_projects["project-1"] = SimpleNamespace(shutdown=shutdown)
    manager._project_leases["project-1"] = {"api-1"}
    await manager.release_project_for_session(
        "project-1", "api-1", keep_warm_seconds=60
    )
    timer = manager._idle_shutdowns["project-1"]

    await manager.shutdown()
    assert timer.cancelled()
    assert shutdowns == ["project-1"] and manager.active_projects == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_final_lease_release_allows_scheduler_job_to_finish_under_maintenance_lock():
    manager = make_manager(RecordingPostgres())
    finished = asyncio.Event()

    async def shutdown():
        async def running_job():
            async with manager.maintenance_service.lock:
                finished.set()

        await asyncio.wait_for(asyncio.create_task(running_job()), timeout=0.2)

    manager.active_projects["project-1"] = SimpleNamespace(shutdown=shutdown)
    manager._project_leases["project-1"] = {"session-1"}

    await asyncio.wait_for(
        manager.release_project_for_session("project-1", "session-1"),
        timeout=0.3,
    )
    assert finished.is_set()
    assert manager.active_projects == {}
    assert manager._project_leases == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_new_lease_waits_for_final_runtime_shutdown():
    manager = make_manager(RecordingPostgres())
    shutting_down = asyncio.Event()
    finish_shutdown = asyncio.Event()

    async def old_shutdown():
        shutting_down.set()
        await finish_shutdown.wait()

    async def new_shutdown():
        pass

    old_state = SimpleNamespace(shutdown=old_shutdown)
    new_state = SimpleNamespace(shutdown=new_shutdown)
    manager.active_projects["project-1"] = old_state
    manager._project_leases["project-1"] = {"session-1"}

    async def get_project(_project_id):
        return {"status": ProjectStatus.ACTIVE.value}

    async def readable_projects(_project_id, *, project_metadata):
        return ["project-1"]

    async def create_project_runtime(**_kwargs):
        return new_state

    manager.get_project = get_project
    manager.get_readable_project_ids = readable_projects
    manager.project_factory.create = create_project_runtime

    release = asyncio.create_task(
        manager.release_project_for_session("project-1", "session-1")
    )
    await shutting_down.wait()
    acquire = asyncio.create_task(
        manager.acquire_project_for_session("project-1", "session-2")
    )
    await asyncio.sleep(0)
    assert not acquire.done()
    assert manager.active_projects["project-1"] is old_state

    finish_shutdown.set()
    await release
    assert await acquire is new_state
    assert manager._project_leases["project-1"] == {"session-2"}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_cancelled_final_release_still_settles_shutdown():
    manager = make_manager(RecordingPostgres())
    shutting_down = asyncio.Event()
    finish_shutdown = asyncio.Event()

    async def shutdown():
        shutting_down.set()
        await finish_shutdown.wait()

    manager.active_projects["project-1"] = SimpleNamespace(shutdown=shutdown)
    manager._project_leases["project-1"] = {"session-1"}
    release = asyncio.create_task(
        manager.release_project_for_session("project-1", "session-1")
    )
    await shutting_down.wait()
    release.cancel()
    await asyncio.sleep(0)
    assert not release.done()
    assert manager._project_leases["project-1"] == {"session-1"}

    finish_shutdown.set()
    with pytest.raises(asyncio.CancelledError):
        await release
    assert manager._project_leases == {}
    assert manager.active_projects == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_final_lease_release_retains_runtime_when_shutdown_fails():
    manager = make_manager(RecordingPostgres())
    attempts = 0

    async def shutdown():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("cleanup failed")

    state = SimpleNamespace(shutdown=shutdown)
    manager.active_projects["project-1"] = state
    manager._project_leases["project-1"] = {"session-1"}

    with pytest.raises(RuntimeError, match="cleanup failed"):
        await manager.release_project_for_session("project-1", "session-1")

    assert manager.active_projects == {"project-1": state}
    assert manager._project_leases == {"project-1": {"session-1"}}

    async def active_project(_project_id):
        return {"status": "active"}

    # Its scheduler and indexer may be stopped: no new chat may use it.
    manager.get_project = active_project
    with pytest.raises(RuntimeError, match="failed shutdown"):
        await manager.acquire_project_for_session("project-1", "session-2")
    assert manager._project_leases == {"project-1": {"session-1"}}

    await manager.release_project_for_session("project-1", "session-1")

    assert manager.active_projects == {}
    assert manager._project_leases == {}
    assert manager._failed_shutdowns == set()


@pytest.mark.runtime
@pytest.mark.no_network
async def test_manager_shutdown_retains_only_failed_runtimes_for_retry():
    manager = make_manager(RecordingPostgres())
    failed_attempts = 0

    async def successful_shutdown():
        return None

    async def retry_shutdown():
        nonlocal failed_attempts
        failed_attempts += 1
        if failed_attempts == 1:
            raise RuntimeError("cleanup failed")

    failed_state = SimpleNamespace(shutdown=retry_shutdown)
    manager.active_projects.update(
        {
            "project-ok": SimpleNamespace(shutdown=successful_shutdown),
            "project-retry": failed_state,
        }
    )
    manager._project_leases.update(
        {
            "project-ok": {"session-ok"},
            "project-retry": {"session-retry"},
        }
    )

    with pytest.raises(RuntimeError, match="Failed to shut down 1 project runtime"):
        await manager.shutdown()

    assert manager.active_projects == {"project-retry": failed_state}
    assert manager._project_leases == {
        "project-retry": {"session-retry"},
    }

    await manager.shutdown()

    assert manager.active_projects == {}
    assert manager._project_leases == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_acquire_bootstraps_once_and_tracks_exact_session_leases():
    manager = make_manager(RecordingPostgres([[project_row()], [project_row()]]))
    calls = []
    state = SimpleNamespace(project_id="project-1")

    async def create(**kwargs):
        calls.append(kwargs)
        return state

    manager.project_factory = SimpleNamespace(create=create)

    assert await manager.acquire_project_for_session("project-1", "session-1") is state
    assert await manager.acquire_project_for_session("project-1", "session-2") is state

    assert calls == [
        {
            "project_id": "project-1",
            "readable_project_ids": [IDENTITY_SCOPE, "project-1"],
        }
    ]
    assert manager._project_leases == {"project-1": {"session-1", "session-2"}}
    with pytest.raises(RuntimeError, match="already holds a lease"):
        await manager.acquire_project_for_session("project-1", "session-1")


@pytest.mark.runtime
@pytest.mark.no_network
async def test_create_project_persists_metadata_and_default_topics(
    monkeypatch,
    tmp_path,
):
    postgres = RecordingPostgres(
        [
            [project_row()],
        ]
    )
    manager = make_manager(
        postgres,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )
    monkeypatch.setattr(
        "core.project.project_manager.uuid.uuid4",
        lambda: "project-1",
    )

    result = await manager.create_project(
        "  Research  ",
        domain_config=make_domain_config(version=0),
    )

    insert = next(
        call
        for call in postgres.calls
        if call[0] == "execute" and "INSERT INTO public.projects" in call[1]
    )
    assert insert[2]["name"] == "Research"
    assert insert[2]["status"] == ProjectStatus.ACTIVE.value
    assert insert[2]["domain_config"]
    assert result["id"] == "project-1"
    assert postgres.transaction_enters == 1
    assert postgres.transaction_exits == 1


@pytest.mark.runtime
@pytest.mark.no_network
async def test_create_project_rejects_empty_name_without_db_access():
    postgres = RecordingPostgres()

    with pytest.raises(ValueError, match="non-empty project name"):
        await make_manager(postgres).create_project(
            "   ",
            domain_config=make_domain_config(version=0),
        )

    assert postgres.calls == []


@pytest.mark.runtime
@pytest.mark.no_network
async def test_create_project_requires_a_complete_identity_domain():
    postgres = RecordingPostgres()
    manager = make_manager(postgres)

    with pytest.raises(ValueError, match="at least one topic"):
        await manager.create_project("Research", domain_config={})

    with pytest.raises(ValueError, match="active 'Identity' topic"):
        await manager.create_project(
            "Research",
            domain_config={
                "topics": {"General": {"active": True}},
                "entity_types": {
                    "Concept": {"topic": "General", "labels": ["concept"]}
                },
            },
        )

    assert postgres.calls == []


@pytest.mark.runtime
@pytest.mark.no_network
async def test_list_projects_normalizes_postgres_rows():
    postgres = RecordingPostgres(
        [[project_row("project-1"), project_row("project-2", name="Writing")]]
    )

    projects = await make_manager(postgres).list_projects()

    assert [project["id"] for project in projects] == [
        "project-1",
        "project-2",
    ]
    assert all(project["allowed_projects"] == [] for project in projects)


@pytest.mark.runtime
@pytest.mark.no_network
async def test_list_projects_preserves_native_timestamps_for_programmatic_callers():
    created_at = datetime(2026, 8, 14, 12, tzinfo=timezone.utc)
    row = project_row()
    row["created_at"] = created_at
    postgres = RecordingPostgres([[row]])

    projects = await make_manager(postgres).list_projects()

    assert projects[0]["created_at"] is created_at


@pytest.mark.runtime
@pytest.mark.no_network
async def test_readable_scope_includes_identity_project_and_valid_allowed_projects():
    postgres = RecordingPostgres(
        [
            [project_row(allowed_projects=["project-2", "missing"])],
            [{"project_id": "project-2"}],
        ]
    )

    readable = await make_manager(postgres).get_readable_project_ids("project-1")

    assert readable == [IDENTITY_SCOPE, "project-1", "project-2"]
    assert "status IN ('active', 'archived')" in postgres.calls[1][1]


@pytest.mark.runtime
@pytest.mark.no_network
async def test_update_project_rejects_scope_change_while_runtime_is_active():
    postgres = RecordingPostgres([[project_row()]])
    manager = make_manager(postgres)
    manager._project_leases["project-1"] = {"session-1"}

    with pytest.raises(WorkspaceConflictError, match="active runtime sessions"):
        await manager.update_project(
            "project-1",
            allowed_projects=["project-2"],
        )

    assert not any(call[0] == "execute" for call in postgres.calls)
    assert manager._project_leases == {"project-1": {"session-1"}}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_update_project_replaces_read_scope_in_postgres():
    postgres = RecordingPostgres(
        [
            [project_row()],
            [{"project_id": "project-2", "status": "active"}],
            [project_row(allowed_projects=["project-2"])],
        ]
    )
    manager = make_manager(postgres)

    result = await manager.update_project(
        "project-1",
        name="Updated",
        allowed_projects=["project-2"],
    )

    writes = [call for call in postgres.calls if call[0] == "execute"]
    assert any("DELETE FROM public.project_read_scopes" in call[1] for call in writes)
    assert any("INSERT INTO public.project_read_scopes" in call[1] for call in writes)
    assert any("UPDATE public.projects SET name" in call[1] for call in writes)
    assert result["allowed_projects"] == ["project-2"]
    assert postgres.transaction_enters == 1
    assert postgres.transaction_exits == 1


@pytest.mark.runtime
@pytest.mark.no_network
async def test_archive_project_refuses_active_runtime_sessions():
    postgres = RecordingPostgres([[project_row()]])
    manager = make_manager(postgres)
    manager._project_leases["project-1"] = {"session-1"}

    with pytest.raises(WorkspaceConflictError, match="cannot be archived"):
        await manager.archive_project("project-1")
    assert manager._project_leases == {"project-1": {"session-1"}}
    assert not any(call[0] == "execute" for call in postgres.calls)


@pytest.mark.runtime
@pytest.mark.no_network
async def test_archive_and_reactivate_project_update_durable_status():
    postgres = RecordingPostgres(
        [
            [project_row()],
            [project_row(status=ProjectStatus.ARCHIVED.value)],
            [project_row(status=ProjectStatus.ARCHIVED.value)],
            [project_row(status=ProjectStatus.ACTIVE.value)],
        ]
    )
    manager = make_manager(postgres)

    async def stop_services(project_id):
        raise RuntimeError("runtime unavailable")  # logged; the archive goes on

    manager.attach_sandbox_manager(SimpleNamespace(stop_services=stop_services))

    archived = await manager.archive_project("project-1")
    reactivated = await manager.reactivate_project("project-1")

    statuses = [
        call[2]["status"]
        for call in postgres.calls
        if call[0] == "execute" and "status = %(status)s" in call[1]
    ]
    assert statuses == [
        ProjectStatus.ARCHIVED.value,
        ProjectStatus.ACTIVE.value,
    ]
    assert archived["status"] == ProjectStatus.ARCHIVED.value
    assert reactivated["status"] == ProjectStatus.ACTIVE.value


@pytest.mark.runtime
@pytest.mark.no_network
async def test_archive_retains_owned_project_files(tmp_path):
    postgres = RecordingPostgres(
        [
            [project_row()],
            [project_row(status=ProjectStatus.ARCHIVED.value)],
        ]
    )
    filesystem_factory = ProjectFilesystemFactory(tmp_path / "projects")
    filesystem = filesystem_factory.for_project("project-1")
    filesystem.write_bytes("documents/source.md", b"keep for reactivation")
    manager = make_manager(postgres, filesystem_factory=filesystem_factory)

    archived = await manager.archive_project("project-1")

    assert archived["status"] == ProjectStatus.ARCHIVED.value
    assert filesystem.read_bytes("documents/source.md") == b"keep for reactivation"


@pytest.mark.runtime
@pytest.mark.no_network
async def test_delete_project_uses_cascading_postgres_boundary(tmp_path):
    postgres = RecordingPostgres([[project_row()]])
    manager = make_manager(
        postgres,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )
    writer = RecordingProjectDeletionWriter()
    manager._project_deletion_writer = writer

    deleted = await manager.delete_project("project-1")

    assert writer.calls == [("ada", "project-1")]
    assert deleted["status"] == ProjectStatus.DELETED.value


@pytest.mark.runtime
@pytest.mark.no_network
async def test_delete_project_invalidates_shared_entity_caches(tmp_path):
    postgres = RecordingPostgres([[project_row()]])
    manager = make_manager(
        postgres,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )
    cache = RecordingEntityCache()
    manager.active_projects["project-2"] = SimpleNamespace(entities=cache)
    writer = RecordingProjectDeletionWriter(
        {
            "projects": 1,
            "entities": 1,
            "affected_entity_ids": [2, 3],
            "cache_project_ids": ["project-2"],
        }
    )
    manager._project_deletion_writer = writer

    deleted = await manager.delete_project("project-1")

    assert deleted["status"] == ProjectStatus.DELETED.value
    assert cache.removed == [[2, 3]]


@pytest.mark.runtime
@pytest.mark.no_network
async def test_delete_project_refuses_active_runtime_sessions(tmp_path):
    manager = make_manager(
        RecordingPostgres([[project_row()]]),
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )
    manager._project_leases["project-1"] = {"session-1"}
    writer = RecordingProjectDeletionWriter()
    manager._project_deletion_writer = writer

    with pytest.raises(WorkspaceConflictError, match="cannot be deleted"):
        await manager.delete_project("project-1")

    assert writer.calls == []
    assert manager._project_leases == {"project-1": {"session-1"}}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_delete_project_stops_loaded_runtime_before_database_deletion(tmp_path):
    manager = make_manager(
        RecordingPostgres([[project_row()]]),
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )
    events = []

    async def shutdown():
        events.append("shutdown")

    manager.active_projects["project-1"] = SimpleNamespace(shutdown=shutdown)
    writer = RecordingProjectDeletionWriter()
    original_delete = writer.delete_project

    async def delete_project(**kwargs):
        events.append("database_delete")
        return await original_delete(**kwargs)

    writer.delete_project = delete_project
    manager._project_deletion_writer = writer

    await manager.delete_project("project-1")

    assert events == ["shutdown", "database_delete"]
    assert manager.active_projects == {}


@pytest.mark.runtime
@pytest.mark.no_network
async def test_delete_project_removes_owned_project_files_after_database_deletion(tmp_path):
    postgres = RecordingPostgres([[project_row()]])
    filesystem_factory = ProjectFilesystemFactory(tmp_path / "projects")
    filesystem = filesystem_factory.for_project("project-1")
    filesystem.write_bytes("PROJECT.md", b"# Research\n")
    filesystem.write_bytes("CONTEXT.md", b"## Context\n")
    filesystem.write_bytes("documents/source.md", b"project-owned source")
    manager = ProjectManager(
        resources=SimpleNamespace(postgres=postgres),
        user_name="ada",
        filesystem_factory=filesystem_factory,
    )
    writer = RecordingProjectDeletionWriter()
    manager._project_deletion_writer = writer

    deleted = await manager.delete_project("project-1")

    assert deleted["status"] == ProjectStatus.DELETED.value
    assert deleted["file_cleanup_status"] == "complete"
    assert not filesystem.root.exists()
    assert writer.completed_file_cleanups == [("ada", "project-1")]


@pytest.mark.runtime
@pytest.mark.no_network
async def test_repeated_delete_retries_pending_file_cleanup(tmp_path, monkeypatch):
    postgres = RecordingPostgres([[project_row()], []])
    filesystem_factory = ProjectFilesystemFactory(tmp_path / "projects")
    filesystem = filesystem_factory.for_project("project-1")
    filesystem.write_bytes("documents/source.md", b"project-owned source")
    manager = ProjectManager(
        resources=SimpleNamespace(postgres=postgres),
        user_name="ada",
        filesystem_factory=filesystem_factory,
    )
    writer = RecordingProjectDeletionWriter()
    manager._project_deletion_writer = writer
    remove_project_directory = filesystem_factory.remove_project_directory

    def fail_cleanup(project_id):
        raise OSError(f"cannot remove {project_id}")

    monkeypatch.setattr(filesystem_factory, "remove_project_directory", fail_cleanup)
    first = await manager.delete_project("project-1")
    monkeypatch.setattr(
        filesystem_factory,
        "remove_project_directory",
        remove_project_directory,
    )

    retried = await manager.delete_project("project-1")

    assert first["file_cleanup_status"] == "pending"
    assert retried == {
        "id": "project-1",
        "status": ProjectStatus.DELETED.value,
        "file_cleanup_status": "complete",
    }
    assert not filesystem.root.exists()
    assert writer.completed_file_cleanups == [("ada", "project-1")]


@pytest.mark.runtime
@pytest.mark.no_network
async def test_project_manager_start_retries_pending_file_cleanup(tmp_path):
    filesystem_factory = ProjectFilesystemFactory(tmp_path / "projects")
    filesystem = filesystem_factory.for_project("project-1")
    filesystem.write_bytes("documents/source.md", b"project-owned source")
    manager = ProjectManager(
        resources=SimpleNamespace(postgres=RecordingPostgres()),
        user_name="ada",
        filesystem_factory=filesystem_factory,
    )
    writer = RecordingProjectDeletionWriter(
        pending_file_cleanup_project_ids=("project-1",)
    )
    manager._project_deletion_writer = writer
    starts = []

    async def start_scheduler():
        starts.append(True)

    manager.maintenance_scheduler = SimpleNamespace(start=start_scheduler)

    await manager.start()

    assert starts == [True]
    assert not filesystem.root.exists()
    assert writer.completed_file_cleanups == [("ada", "project-1")]


@pytest.mark.runtime
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ([], "does not exist"),
        ([project_row(status=ProjectStatus.ARCHIVED.value)], "archived"),
    ],
)
async def test_acquire_project_requires_existing_active_project(rows, message):
    manager = make_manager(RecordingPostgres([rows]))

    with pytest.raises(ValueError, match=message):
        await manager.acquire_project_for_session("project-1", "session-1")
