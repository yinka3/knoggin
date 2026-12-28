import asyncio
import io
import json
import zipfile
from types import SimpleNamespace

import httpx

from app import create_app
from common.schema.document import FolderScanSettings
from common.schema.settings import DocumentSettings, IngestionSettings
from core.knowledge.documents.filesystem import ProjectFilesystemFactory
from routes.projects import DEFAULT_DOMAIN

SOURCE = "project-1"
TURNS = [
    {"user_content": "I planted tomatoes.", "user_timestamp": "2026-05-01T10:00:00+00:00",
     "assistant_content": "Nice.", "assistant_timestamp": "2026-05-01T10:00:05+00:00"},
    {"assistant_content": "Reminder: water them.",
     "assistant_timestamp": "2026-05-02T08:00:00+00:00"},
]


def _exercise(monkeypatch, tmp_path, check, *, fail_links=False):
    factory = ProjectFilesystemFactory(tmp_path / "library")
    source = factory.for_project(SOURCE)
    source.write_bytes("PROJECT.md", b"# Garden\n\nVegetables.\n")
    source.write_bytes("CONTEXT.md", b"engine owned")
    source.write_bytes("beds/plan.md", b"Row 1: tomatoes")
    source.write_bytes("beds/empty.txt", b"", _allow_empty=True)
    calls = []
    rows = {SOURCE: {
        "id": SOURCE, "name": "Garden / 2026", "description": "Vegetables.",
        "status": "active", "workspaces": {"beds": {"read_only": True}},
        "connections": [], "sandbox_profile": "minimal",
    }}

    class Session:
        def __init__(self, project_id):
            self.project_id = project_id

        async def import_exchanges(self, turns):
            calls.append(("import", self.project_id, [type(turn).__name__ for turn in turns]))
            return []

    class Sessions:
        user_name = "ada"

        async def create_session(self, **kwargs):
            calls.append(("session", kwargs))
            return Session(kwargs["project_id"])

        async def unload_idle_sessions(self, project_id):
            calls.append(("unload", project_id))

    class Documents:
        def __init__(self, project_id):
            self.project_id = project_id

        async def list_saved_web_links(self, *, limit, before):
            return [{"url": "https://seeds.example", "title": "Seeds", "summary": None,
                     "updated_at": "2026-05-01T00:00:00+00:00",
                     "link_id": "6f1c1b7e-2d7a-4a7e-9c1e-3a1d2b3c4d5e"}]

        async def save_web_link(self, **link):
            if fail_links:
                raise ValueError("refused")
            calls.append(("link", self.project_id, link))

    class Semantic:
        async def add_user_notes(self, *, user_name, project_id, notes):
            calls.append(("notes", project_id, notes))

    class Projects:
        async def get_project(self, project_id):
            return rows.get(project_id)

        async def get_domain_config(self, project_id):
            return DEFAULT_DOMAIN.with_version(4)

        async def get_document_scan_settings(self, project_id):
            return FolderScanSettings(include_hidden=True)

        async def get_default_run_depth(self, project_id):
            return "research"

        def project_filesystem(self, project_id):
            return factory.for_project(project_id)

        async def create_project(self, **kwargs):
            calls.append(("create", kwargs))
            rows["project-2"] = {
                "id": "project-2", "name": kwargs["name"], "status": "active",
                "description": kwargs["description"],
            }
            factory.for_project("project-2").write_bytes("PROJECT.md", b"# placeholder")
            return rows["project-2"]

        async def add_workspace(self, project_id, name, *, read_only):
            calls.append(("workspace", project_id, name, read_only))

        async def save_document_scan_settings(self, project_id, settings):
            calls.append(("scan", project_id, settings.include_hidden))

        async def save_default_run_depth(self, project_id, depth):
            calls.append(("depth", project_id, depth))

        async def acquire_project_for_session(self, project_id, lease_id):
            return SimpleNamespace(
                document_service=Documents(project_id), project_semantic_processor=Semantic(),
            )

        async def release_project_for_session(self, project_id, lease_id, keep_warm_seconds):
            pass

        async def delete_project(self, project_id):
            calls.append(("delete", project_id))
            rows.pop(project_id)

    async def read_turns(pg, *, user_name, project_id):
        return [{"model": "model-a", "enabled_tools": None,
                 "created_at": "2026-05-01T00:00:00+00:00", "turns": TURNS}]

    async def notes(runtime, project_id):
        return {"notes": [{"block_id": "b1", "section_key": "current_state",
                           "markdown": "- Grows tomatoes"}]}

    async def start(**_kwargs):
        async def shutdown():
            pass

        return SimpleNamespace(
            projects=Projects(), sessions=Sessions(), shutdown=shutdown,
            resources=SimpleNamespace(postgres=object()),
            config_manager=SimpleNamespace(config=SimpleNamespace(developer_settings=SimpleNamespace(
                documents=DocumentSettings(), ingestion=IngestionSettings(max_import_exchanges=1),
            ))),
        )

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    monkeypatch.setattr("core.project.project_bundle.read_session_turns", read_turns)
    monkeypatch.setattr("routes.project_bundle._notes", notes)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def run():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                await check(client, calls, factory)

    asyncio.run(run())


def test_an_export_imports_as_a_new_project_that_rebuilds_its_memory(monkeypatch, tmp_path):
    async def check(client, calls, factory):
        exported = await client.get(f"/v1/projects/{SOURCE}/export")
        assert exported.status_code == 200
        assert exported.headers["content-type"] == "application/zip"
        assert 'filename="Garden-2026.knoggin.zip"' in exported.headers["content-disposition"]
        with zipfile.ZipFile(io.BytesIO(exported.content)) as archive:
            manifest = json.loads(archive.read("manifest.json"))
            names = sorted(archive.namelist())
        # The engine's CONTEXT.md stays out; the project's own files go in.
        assert names == ["files/PROJECT.md", "files/beds/empty.txt", "files/beds/plan.md",
                         "manifest.json"]
        assert manifest["counts"] == {"sessions": 1, "turns": 2, "context_notes": 1,
                                      "links": 1, "files": 3}
        assert manifest["project"]["domain"]["version"] == 4

        imported = await client.post("/v1/projects/import", content=exported.content)
        assert imported.status_code == 201
        body = imported.json()
        assert body["project"]["id"] == "project-2"
        assert body["imported"] == {"sessions": 1, "turns": 2, "context_notes": 1,
                                    "links": 1, "files": 3}

        create = next(call[1] for call in calls if call[0] == "create")
        assert create["name"] == "Garden / 2026" and create["domain_config"]["version"] == 0
        assert create["sandbox_profile"] == "minimal"
        target = factory.for_project("project-2")
        assert target.read_bytes("PROJECT.md") == b"# Garden\n\nVegetables.\n"
        assert target.read_bytes("beds/plan.md") == b"Row 1: tomatoes"
        events = [call for call in calls if call[0] != "create"]
        assert events == [
            ("workspace", "project-2", "beds", True),
            ("scan", "project-2", True),
            ("depth", "project-2", "research"),
            ("notes", "project-2", [("current_state", "- Grows tomatoes")]),
            ("link", "project-2", {"url": "https://seeds.example", "title": "Seeds",
                                   "summary": None}),
            ("session", {"project_id": "project-2", "model": "model-a", "enabled_tools": None}),
            # Imported in batches of the configured size.
            ("import", "project-2", ["ImportedExchange"]),
            ("import", "project-2", ["ImportedAssistantTurn"]),
            ("unload", "project-2"),
        ]

    _exercise(monkeypatch, tmp_path, check)


def test_a_bad_export_creates_nothing_and_a_failed_import_is_removed(monkeypatch, tmp_path):
    async def check(client, calls, factory):
        refused = await client.post("/v1/projects/import", content=b"not a zip")
        assert refused.status_code == 422
        assert refused.json()["error"]["code"] == "invalid_export"
        assert calls == []

        exported = await client.get(f"/v1/projects/{SOURCE}/export")
        failed = await client.post("/v1/projects/import", content=exported.content)
        assert failed.status_code == 422
        assert failed.json()["error"]["code"] == "invalid_export"
        assert ("delete", "project-2") in calls

        missing = await client.get("/v1/projects/nope/export")
        assert missing.status_code == 404

    _exercise(monkeypatch, tmp_path, check, fail_links=True)
