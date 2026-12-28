import asyncio
from types import SimpleNamespace

import httpx

from app import create_app
from common.exceptions import WorkspaceConflictError
from core.project.domain_config_store import DomainConfigConflict


class _Maintenance:
    def __init__(self):
        self.calls = []

    async def preview_entity_cleanup(self, project_id, *, limit):
        self.calls.append(("cleanup_preview", project_id, limit))
        return {"project_id": project_id, "candidates": [
            {"entity_id": 7, "canonical_name": "Widget", "message_reference_count": 2},
        ]}

    async def apply_entity_cleanup(self, project_id, *, entity_ids):
        self.calls.append(("cleanup", project_id, entity_ids))
        if 99 in entity_ids:
            raise ValueError("Entity cleanup selection contains IDs outside the project: [99]")
        return {"project_id": project_id, "deleted_entity_ids": entity_ids}

    async def preview_historical_reclassification(self, project_id, *, limit):
        self.calls.append(("reclassification_preview", project_id, limit))
        return {"domain_version": 3, "scanned": 1, "changed": 1, "unchanged": 0,
                "unmapped": 0, "changes": [{"entity_id": 7, "new_type": "Place"}]}

    async def reclassify_historical_entities(self, project_id, **chosen):
        self.calls.append(("reclassification", project_id, chosen))
        if chosen["expected_domain_version"] == 2:
            raise DomainConfigConflict(2, 3)
        if chosen["expected_domain_version"] == 9:
            raise WorkspaceConflictError(
                "busy", details={"active_project_ids": ["p2"]}
            )
        return {"domain_version": 3, "scanned": 1, "updated": 1, "unchanged": 0,
                "unmapped": 0, "conflicts": 0, "batches": 1, "truncated": False}

    async def preview_historical_relationship_normalization(self, project_id, *, limit):
        self.calls.append(("normalization_preview", project_id, limit))
        return {"domain_version": 3, "scanned": 0, "changes": []}

    async def normalize_historical_relationships(self, project_id, **chosen):
        self.calls.append(("normalization", project_id, chosen))
        if chosen["expected_domain_version"] == 9:
            raise WorkspaceConflictError(
                "busy", details={"active_project_ids": ["p2"]}
            )
        return {"domain_version": 3, "scanned": 4, "updated": 2}


def _serve(monkeypatch, tmp_path, maintenance):
    class Projects:
        maintenance_service = maintenance

        async def get_project(self, project_id):
            return {"p1": {"status": "active"}, "old": {"status": "archived"}}.get(project_id)

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(projects=Projects(), shutdown=shutdown)

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    return create_app(user_name="ada", config_dir=tmp_path)


def _exercise(app, steps):
    async def run():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                await steps(client)

    asyncio.run(run())


def test_entity_cleanup_previews_then_deletes_only_what_was_chosen(monkeypatch, tmp_path):
    maintenance = _Maintenance()
    app = _serve(monkeypatch, tmp_path, maintenance)
    url = "/v1/projects/p1/maintenance/entity-cleanup"

    async def steps(client):
        preview = await client.get(url, params={"limit": 20})
        assert preview.status_code == 200
        assert preview.json()["candidates"][0]["entity_id"] == 7
        assert (await client.get(url)).status_code == 200
        for bad in ("0", "101", "x"):
            response = await client.get(url, params={"limit": bad})
            assert response.status_code == 422, bad
            assert response.json()["error"]["code"] == "invalid_limit"

        done = await client.post(url, json={"entity_ids": [7, 8]})
        assert done.status_code == 200
        assert done.json() == {"project_id": "p1", "deleted_entity_ids": [7, 8]}

        outside = await client.post(url, json={"entity_ids": [99]})
        assert outside.status_code == 422
        assert outside.json()["error"]["code"] == "entities_not_in_project"

        for bad in ({}, {"entity_ids": []}, {"entity_ids": [1]}, {"entity_ids": [7, 7]},
                    {"entity_ids": [0]}, {"entity_ids": ["7"]}, {"entity_ids": [True]},
                    {"entity_ids": [7], "other": 1}):
            response = await client.post(url, json=bad)
            assert response.status_code == 422, bad
            assert response.json()["error"]["code"] == "invalid_cleanup", bad

        # An archived project can be looked at but not changed.
        archived = "/v1/projects/old/maintenance/entity-cleanup"
        assert (await client.get(archived)).status_code == 200
        refused = await client.post(archived, json={"entity_ids": [7]})
        assert refused.status_code == 409
        assert refused.json()["error"]["code"] == "project_archived"
        assert (await client.get(
            "/v1/projects/missing/maintenance/entity-cleanup")).status_code == 404

    _exercise(app, steps)
    assert ("cleanup_preview", "p1", 20) in maintenance.calls
    assert ("cleanup_preview", "p1", 100) in maintenance.calls
    deletes = [call for call in maintenance.calls if call[0] == "cleanup"]
    assert deletes == [("cleanup", "p1", [7, 8]), ("cleanup", "p1", [99])]


def test_reclassification_applies_the_previewed_domain_version(monkeypatch, tmp_path):
    maintenance = _Maintenance()
    app = _serve(monkeypatch, tmp_path, maintenance)
    url = "/v1/projects/p1/maintenance/reclassification"

    async def steps(client):
        preview = await client.get(url)
        assert preview.json()["domain_version"] == 3
        assert (await client.get(url, params={"limit": 1001})).status_code == 422

        done = await client.post(url, json={"expected_domain_version": 3})
        assert done.status_code == 200
        assert done.json()["updated"] == 1

        stale = await client.post(url, json={"expected_domain_version": 2})
        assert stale.status_code == 409
        assert stale.json()["error"] == {
            "code": "domain_version_conflict", "message": "Domain configuration changed",
            "expected_version": 2, "actual_version": 3,
        }

        busy = await client.post(url, json={"expected_domain_version": 9})
        assert busy.status_code == 409
        assert busy.json()["error"]["code"] == "projects_busy"
        assert busy.json()["error"]["active_project_ids"] == ["p2"]

        for bad in ({}, {"expected_domain_version": -1}, {"expected_domain_version": "3"},
                    {"expected_domain_version": 3, "batch_size": 0},
                    {"expected_domain_version": 3, "batch_size": 1001},
                    {"expected_domain_version": 3, "max_entities": 0},
                    {"expected_domain_version": 3, "other": 1}):
            response = await client.post(url, json=bad)
            assert response.status_code == 422, bad
        assert (await client.post("/v1/projects/old/maintenance/reclassification",
                                  json={"expected_domain_version": 3})).status_code == 409

    _exercise(app, steps)
    assert ("reclassification_preview", "p1", 1000) in maintenance.calls
    applied = [call for call in maintenance.calls if call[0] == "reclassification"]
    assert applied[0] == ("reclassification", "p1", {
        "expected_domain_version": 3, "batch_size": 100, "max_entities": None,
    })


def test_relationship_normalization_previews_and_applies(monkeypatch, tmp_path):
    maintenance = _Maintenance()
    app = _serve(monkeypatch, tmp_path, maintenance)
    url = "/v1/projects/p1/maintenance/relationship-normalization"

    async def steps(client):
        assert (await client.get(url, params={"limit": 5})).json()["domain_version"] == 3
        done = await client.post(
            url, json={"expected_domain_version": 3, "batch_size": 50, "max_relationships": 10}
        )
        assert done.json() == {"domain_version": 3, "scanned": 4, "updated": 2}
        busy = await client.post(url, json={"expected_domain_version": 9})
        assert busy.json()["error"]["code"] == "projects_busy"
        bad = await client.post(url, json={"expected_domain_version": 3, "max_entities": 5})
        assert bad.json()["error"]["code"] == "invalid_normalization"

    _exercise(app, steps)
    assert ("normalization_preview", "p1", 5) in maintenance.calls
    assert ("normalization", "p1", {
        "expected_domain_version": 3, "batch_size": 50, "max_relationships": 10,
    }) in maintenance.calls
