import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import httpx

from app import create_app
from common.exceptions import WorkspaceConflictError


def test_workspaces_are_added_removed_and_shown_on_documents(monkeypatch, tmp_path):
    workspaces = {}
    folders = []

    class Documents:
        async def create_project_folder(self, path):
            if path == "notes.md":
                raise NotADirectoryError(path)
            folders.append(path)
            return {"relative_path": path}

        async def list_documents(self, **options):
            stamp = datetime(2026, 10, 27, tzinfo=timezone.utc)
            return [
                {"document_id": "d1", "relative_path": "backend/main.py", "created_at": stamp},
                {"document_id": "d2", "relative_path": "PROJECT.md", "created_at": stamp},
                {"document_id": "d3", "relative_path": "other/x.md", "created_at": stamp},
            ]

    class Projects:
        async def get_project(self, project_id):
            if project_id != "p1":
                return None
            return {"id": "p1", "name": "Repos", "status": "active", "workspaces": workspaces}

        async def add_workspace(self, project_id, name, *, read_only=False):
            if name in workspaces or len(workspaces) == 2:
                raise ValueError("unavailable")
            workspaces[name] = {"read_only": read_only}
            return dict(workspaces)

        async def update_workspace(self, project_id, name, changes):
            if name not in workspaces:
                return None
            workspaces[name] = {**workspaces[name], **changes}
            return dict(workspaces)

        async def remove_workspace(self, project_id, name):
            if name == "backend":
                raise WorkspaceConflictError("has documents")
            if name not in workspaces:
                return None
            del workspaces[name]
            return dict(workspaces)

        async def acquire_project_for_session(self, project_id, lease_id):
            return SimpleNamespace(document_service=Documents())

        async def release_project_for_session(self, project_id, lease_id, **_options):
            pass

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(projects=Projects(), shutdown=shutdown)

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                base = "/v1/projects/p1/workspaces"
                added = await client.post(base, json={"name": "backend"})
                assert added.status_code == 201
                assert added.json() == {"workspaces": [{"name": "backend", "read_only": False}]}
                assert folders == ["backend"]
                assert (await client.post(base, json={"name": "a/b"})).status_code == 422
                assert (await client.post(base, json={"name": ".git"})).status_code == 422
                clash = await client.post(base, json={"name": "notes.md"})
                assert clash.status_code == 409 and list(workspaces) == ["backend"]
                await client.post(base, json={"name": "frontend", "read_only": True})
                full = await client.post(base, json={"name": "infra"})
                assert full.json()["error"]["code"] == "workspace_unavailable"

                project = (await client.get("/v1/projects/p1")).json()
                assert project["workspaces"] == [
                    {"name": "backend", "read_only": False},
                    {"name": "frontend", "read_only": True},
                ]
                patched = await client.patch(base + "/frontend", json={"read_only": False})
                assert patched.json()["workspaces"][1] == {"name": "frontend", "read_only": False}
                bad = await client.patch(base + "/frontend", json={"colour": "red"})
                assert bad.status_code == 422
                assert (await client.patch(base + "/nope", json={"read_only": True})).status_code == 404
                listed = (await client.get("/v1/projects/p1/documents")).json()["items"]
                assert [item["workspace"] for item in listed] == ["backend", None, None]

                busy = await client.delete(base + "/backend")
                assert busy.json()["error"]["code"] == "workspace_not_empty"
                assert (await client.delete(base + "/frontend")).json() == {
                    "workspaces": [{"name": "backend", "read_only": False}]
                }
                assert (await client.delete(base + "/frontend")).status_code == 404

    asyncio.run(exercise())


def test_a_failed_folder_always_undoes_the_workspace(monkeypatch, tmp_path):
    workspaces, removed = {}, []
    state = SimpleNamespace(folder_error=RuntimeError("disk gone"), undo_fails=False)

    class Documents:
        async def create_project_folder(self, path):
            raise state.folder_error

    class Projects:
        async def get_project(self, project_id):
            return {"id": "p1", "name": "Repos", "status": "active", "workspaces": workspaces}

        async def add_workspace(self, project_id, name, *, read_only=False):
            workspaces[name] = {"read_only": read_only}
            return dict(workspaces)

        async def remove_workspace(self, project_id, name):
            removed.append(name)
            if state.undo_fails:
                raise RuntimeError("database down")
            workspaces.pop(name, None)
            return dict(workspaces)

        async def acquire_project_for_session(self, project_id, lease_id):
            return SimpleNamespace(document_service=Documents())

        async def release_project_for_session(self, project_id, lease_id, **_options):
            pass

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(projects=Projects(), shutdown=shutdown)

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://test",
            ) as client:
                base = "/v1/projects/p1/workspaces"
                # An unexpected failure is a 500, but the workspace is undone.
                assert (await client.post(base, json={"name": "backend"})).status_code == 500
                assert removed == ["backend"] and workspaces == {}

                # A failed undo is logged; the name clash still answers 409.
                state.folder_error, state.undo_fails = NotADirectoryError("x"), True
                response = await client.post(base, json={"name": "notes"})
                assert response.status_code == 409
                assert removed == ["backend", "notes"]

    asyncio.run(exercise())


def test_a_sandbox_profile_can_be_set_and_cleared(monkeypatch, tmp_path):
    calls = []

    class Projects:
        async def get_project(self, project_id):
            return {"id": "p1", "name": "Repos", "status": "active", "workspaces": {},
                    "sandbox_profile": "cpp"}

        async def create_project(self, **kwargs):
            calls.append(("create", kwargs.get("sandbox_profile")))
            return {"id": "p2", "name": kwargs["name"], "status": "active",
                    "sandbox_profile": kwargs.get("sandbox_profile")}

        async def update_project(self, project_id, **changes):
            calls.append(("update", changes))
            return {"id": project_id, "name": "Repos", "status": "active"}

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(projects=Projects(), shutdown=shutdown)

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                created = await client.post("/v1/projects", json={"name": "C", "sandbox_profile": "cpp"})
                assert created.status_code == 201 and created.json()["sandbox_profile"] == "cpp"
                bad = await client.post("/v1/projects", json={"name": "C", "sandbox_profile": "rust"})
                assert bad.status_code == 422
                await client.patch("/v1/projects/p1", json={"sandbox_profile": "go"})
                await client.patch("/v1/projects/p1", json={"sandbox_profile": None})
                assert calls == [
                    ("create", "cpp"),
                    ("update", {"sandbox_profile": "go"}),
                    ("update", {"clear_sandbox_profile": True}),
                ]

    asyncio.run(exercise())


def test_lifecycle_changes_unload_idle_chats_first_and_busy_ones_block(monkeypatch, tmp_path):
    events = []

    class Projects:
        async def get_project(self, project_id):
            return {"id": project_id, "name": "P", "status": "active", "workspaces": {}}

        async def update_project(self, project_id, **changes):
            events.append(("update", changes))
            raise WorkspaceConflictError("a chat is running")

        async def archive_project(self, project_id):
            events.append(("archive", project_id))
            return {"id": project_id, "name": "P", "status": "archived", "workspaces": {}}

    async def unload_idle_sessions(project_id):
        events.append(("unload", project_id))
        return 1

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(
            projects=Projects(), shutdown=shutdown,
            sessions=SimpleNamespace(unload_idle_sessions=unload_idle_sessions),
        )

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                archived = await client.post("/v1/projects/p1/archive")
                assert archived.status_code == 200
                busy = await client.patch("/v1/projects/p1", json={"allowed_projects": []})
                assert busy.status_code == 409 and busy.json()["error"]["code"] == "project_busy"
                assert events == [
                    ("unload", "p1"), ("archive", "p1"),
                    ("unload", "p1"), ("update", {"allowed_projects": []}),
                ]

    asyncio.run(exercise())


def test_workspace_lease_failure_and_cleared_description(monkeypatch, tmp_path):
    updates = []

    class Projects:
        async def get_project(self, project_id):
            return {"id": "p1", "name": "Repos", "status": "active", "workspaces": {}}

        async def add_workspace(self, project_id, name, *, read_only=False):
            return {name: {"read_only": read_only}}

        async def remove_workspace(self, project_id, name):
            return {}

        async def update_project(self, project_id, **changes):
            updates.append(changes)
            return {"id": project_id, "name": "Repos", "status": "active", "description": ""}

        async def acquire_project_for_session(self, project_id, lease_id):
            raise ValueError("Project 'p1' is archived and cannot create or resume sessions")

        async def release_project_for_session(self, project_id, lease_id, **_options):
            pass

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(projects=Projects(), shutdown=shutdown)

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                # A lease refusal is not a file-name clash.
                refused = await client.post("/v1/projects/p1/workspaces", json={"name": "backend"})
                assert refused.status_code == 409
                assert refused.json()["error"]["code"] == "project_unavailable"
                cleared = await client.patch("/v1/projects/p1", json={"description": None})
                assert cleared.status_code == 200
                assert updates == [{"description": ""}]

    asyncio.run(exercise())
