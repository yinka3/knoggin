import asyncio
from types import SimpleNamespace

import httpx

from app import create_app


def _review(review_id, kind="relationship_conflict", status="open"):
    return SimpleNamespace(
        review_id=review_id, scope="project", project_id="p1", kind=kind,
        reasoning="Two cities for one person", proposed_plan={"kind": "conflict_resolution"},
        expected_state={}, status=status, created_at=None, resolved_at=None,
    )


class _Maintenance:
    """Conflicts c1 (open), c2 (dismissed) and c3 (resolved), plus one other review."""

    def __init__(self):
        self.resolved = {"c3": {"resolution_kind": "not_a_conflict", "resolution_note": None,
                                "resolved_by": "ada", "resolved_at": "2026-12-28T00:00:00Z"}}
        self.statuses = {"c1": "open", "c2": "dismissed", "c3": "applied"}
        self.calls = []
        self.close_before_write = False

    async def list_maintenance_reviews(self, project_id):
        return [_review(cid, status=status) for cid, status in self.statuses.items()] + [
            _review("r9", kind="entity_merge"),
        ]

    async def get_conflict_group(self, project_id, conflict_id):
        if conflict_id not in self.statuses:
            raise FileNotFoundError("Conflict group not found")
        return {"review_id": conflict_id, "kind": "relationship_conflict",
                "status": self.statuses[conflict_id],
                "resolution": self.resolved.get(conflict_id)}

    async def resolve_conflict_group(self, project_id, conflict_id, **chosen):
        self.calls.append((project_id, conflict_id, chosen))
        if self.close_before_write:
            self.statuses[conflict_id] = "stale"
            raise ValueError("Resolved conflict is missing its resolution record")
        self.statuses[conflict_id] = "applied"
        self.resolved.setdefault(conflict_id, {
            "resolution_kind": chosen["resolution_kind"],
            "resolution_note": chosen["resolution_note"],
            "resolved_by": chosen["resolved_by"], "resolved_at": "now",
        })
        stored = self.resolved[conflict_id]
        return SimpleNamespace(
            conflict_id=conflict_id, status="resolved", kind="possible_state_change",
            origin="background_discovery", resolution_kind=stored["resolution_kind"],
            resolution_note=stored["resolution_note"],
        )


def _serve(monkeypatch, tmp_path, maintenance):
    class Projects:
        maintenance_service = maintenance

        async def get_project(self, project_id):
            return {"p1": {"status": "active"}, "old": {"status": "archived"}}.get(project_id)

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(projects=Projects(), sessions=SimpleNamespace(user_name="ada"),
                               shutdown=shutdown)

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


def test_conflicts_are_listed_by_status_and_shown_with_their_resolution(monkeypatch, tmp_path):
    app = _serve(monkeypatch, tmp_path, _Maintenance())
    base = "/v1/projects/p1/maintenance/conflicts"

    async def steps(client):
        ids = lambda response: [c["review_id"] for c in response.json()["conflicts"]]  # noqa: E731
        assert ids(await client.get(base)) == ["c1"]
        assert ids(await client.get(base, params={"status": "closed"})) == ["c2", "c3"]
        assert ids(await client.get(base, params={"status": "all"})) == ["c1", "c2", "c3"]
        assert (await client.get(base, params={"status": "stale"})).status_code == 422

        resolved = (await client.get(f"{base}/c3")).json()
        assert resolved["resolution"]["resolution_kind"] == "not_a_conflict"
        missing = await client.get(f"{base}/nope")
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "conflict_not_found"
        # Archived projects can still be read.
        assert (await client.get("/v1/projects/old/maintenance/conflicts")).status_code == 200

    _exercise(app, steps)


def test_resolving_a_conflict_records_the_users_classification(monkeypatch, tmp_path):
    maintenance = _Maintenance()
    app = _serve(monkeypatch, tmp_path, maintenance)
    base = "/v1/projects/p1/maintenance/conflicts"

    async def steps(client):
        done = await client.post(f"{base}/c1/resolution", json={
            "resolution_kind": "normal_temporal_change", "resolution_note": "Moved in May",
        })
        assert done.status_code == 200
        assert done.json() == {
            "conflict_id": "c1", "status": "resolved", "kind": "possible_state_change",
            "origin": "background_discovery", "resolution_kind": "normal_temporal_change",
            "resolution_note": "Moved in May",
        }

        # The same resolution again is answered from what was stored.
        again = await client.post(f"{base}/c1/resolution", json={
            "resolution_kind": "normal_temporal_change", "resolution_note": "Moved in May",
        })
        assert again.status_code == 200
        changed = await client.post(f"{base}/c1/resolution",
                                    json={"resolution_kind": "confirmed_conflict"})
        assert changed.status_code == 409
        assert changed.json()["error"]["code"] == "conflict_already_resolved"
        assert changed.json()["error"]["resolution"]["resolution_kind"] == "normal_temporal_change"

        dismissed = await client.post(f"{base}/c2/resolution",
                                      json={"resolution_kind": "not_a_conflict"})
        assert dismissed.status_code == 409
        assert dismissed.json()["error"]["code"] == "conflict_closed"
        assert dismissed.json()["error"]["conflict_status"] == "dismissed"

        assert (await client.post(f"{base}/nope/resolution",
                                  json={"resolution_kind": "not_a_conflict"})).status_code == 404
        for bad in ({}, {"resolution_kind": "maybe"}, {"resolution_kind": "custom"},
                    {"resolution_kind": "custom", "resolution_note": ""},
                    {"resolution_kind": "not_a_conflict", "resolution_note": "x" * 2001},
                    {"resolution_kind": "not_a_conflict", "resolved_by": "someone"}):
            response = await client.post(f"{base}/c1/resolution", json=bad)
            assert response.status_code == 422, bad
            assert response.json()["error"]["code"] == "invalid_resolution", bad
        archived = await client.post("/v1/projects/old/maintenance/conflicts/c1/resolution",
                                     json={"resolution_kind": "not_a_conflict"})
        assert archived.status_code == 409
        assert archived.json()["error"]["code"] == "project_archived"

    _exercise(app, steps)
    assert maintenance.calls[0] == ("p1", "c1", {
        "resolution_kind": "normal_temporal_change", "resolution_note": "Moved in May",
        "resolved_by": "ada",
    })
    # Refusals never reach the write.
    assert len(maintenance.calls) == 2


def test_a_conflict_closed_during_the_write_is_reported_as_closed(monkeypatch, tmp_path):
    maintenance = _Maintenance()
    maintenance.close_before_write = True
    app = _serve(monkeypatch, tmp_path, maintenance)

    async def steps(client):
        response = await client.post("/v1/projects/p1/maintenance/conflicts/c1/resolution",
                                     json={"resolution_kind": "not_a_conflict"})
        assert response.status_code == 409
        assert response.json()["error"] == {
            "code": "conflict_closed", "message": "Conflict was dismissed or its evidence changed",
            "conflict_status": "stale",
        }

    _exercise(app, steps)
