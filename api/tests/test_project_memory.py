import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import httpx

from app import create_app

LOOP_ID = "6f1c1b7e-2d7a-4a7e-9c1e-3a1d2b3c4d5e"
CREATED = datetime(2026, 12, 20, 9, tzinfo=timezone.utc)


def _loop(**overrides):
    loop = {
        "loop_id": LOOP_ID, "agent_id": "agent-1", "kind": "follow_up",
        "statement": "Ask about Sarah.", "due_at": None, "mention_terms": ("Sarah",),
        "at_next_session": True, "status": "open", "close_note": None,
        "source_session_id": "chat-1", "source_message_id": 41,
        "last_surfaced_session_id": None, "last_surfaced_at": None,
        "created_at": CREATED, "expires_at": None, "closed_at": None, "expired": False,
    }
    return loop | overrides


def _exercise(monkeypatch, tmp_path, calls, check):
    status = {"project-1": "active", "project-2": "archived"}

    class Loops:
        def __init__(self, client, *, user_name, project_id):
            calls.append(("store", user_name, project_id))

        async def list_loops(self, *, status, limit):
            calls.append(("list", status, limit))
            return [_loop()]

        async def close(self, loop_id, *, outcome, note):
            calls.append(("close", loop_id, outcome, note))
            return loop_id == LOOP_ID

        async def delete(self, loop_id):
            calls.append(("delete", loop_id))
            return loop_id == LOOP_ID

    class Salience:
        def __init__(self, client, *, user_name, project_id):
            calls.append(("salience", user_name, project_id))

        async def scores(self, *, limit):
            return [{"entity_id": 7, "canonical_name": "Sarah Okafor",
                     "topic": "People", "score": 2.34567}]

    class Projects:
        async def get_project(self, project_id):
            return {"status": status[project_id]} if project_id in status else None

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(
            projects=Projects(), shutdown=shutdown,
            resources=SimpleNamespace(postgres=object()),
            sessions=SimpleNamespace(user_name="ada"),
        )

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    monkeypatch.setattr("routes.project_memory.OpenLoopStore", Loops)
    monkeypatch.setattr("routes.project_memory.SalienceStore", Salience)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def run():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                await check(client)

    asyncio.run(run())


def test_listing_open_loops_shows_them_and_checks_the_query(monkeypatch, tmp_path):
    calls = []

    async def check(client):
        listed = await client.get("/v1/projects/project-1/open-loops")
        assert listed.status_code == 200
        [loop] = listed.json()["loops"]
        assert loop["loop_id"] == LOOP_ID and loop["mention_terms"] == ["Sarah"]
        assert loop["created_at"] == "2026-12-20T09:00:00+00:00" and loop["due_at"] is None
        # Archived projects can still be read.
        archived = await client.get("/v1/projects/project-2/open-loops?status=all&limit=200")
        assert archived.status_code == 200
        for query in ("status=maybe", "limit=0", "limit=201", "limit=x"):
            bad = await client.get(f"/v1/projects/project-1/open-loops?{query}")
            assert bad.status_code == 422 and bad.json()["error"]["code"] == "invalid_query"
        assert (await client.get("/v1/projects/project-9/open-loops")).status_code == 404

    _exercise(monkeypatch, tmp_path, calls, check)
    assert ("store", "ada", "project-1") in calls
    assert [call for call in calls if call[0] == "list"] == [
        ("list", "open", 50), ("list", "all", 200),
    ]


def test_the_user_can_close_or_remove_a_loop_only_where_it_can_change(monkeypatch, tmp_path):
    calls = []
    base = "/v1/projects/project-1/open-loops"

    async def check(client):
        closed = await client.post(
            f"{base}/{LOOP_ID}/close", json={"outcome": "dropped", "note": "She replied."}
        )
        assert closed.status_code == 200
        assert closed.json() == {"loop_id": LOOP_ID, "status": "dropped"}
        for body in ({"outcome": "maybe"}, {"outcome": "done", "extra": 1},
                     {"outcome": "done", "note": "x" * 501}):
            bad = await client.post(f"{base}/{LOOP_ID}/close", json=body)
            assert bad.status_code == 422
        bad_json = await client.post(f"{base}/{LOOP_ID}/close", content=b"{")
        assert bad_json.status_code == 422
        for loop_id in ("not-a-uuid", "00000000-0000-0000-0000-000000000001"):
            missing = await client.post(f"{base}/{loop_id}/close", json={"outcome": "done"})
            assert missing.status_code == 404
            assert (await client.delete(f"{base}/{loop_id}")).status_code == 404
        removed = await client.delete(f"{base}/{LOOP_ID}")
        assert removed.status_code == 200 and removed.json() == {"deleted": LOOP_ID}
        # Archived projects cannot be changed.
        archived = "/v1/projects/project-2/open-loops"
        assert (await client.post(
            f"{archived}/{LOOP_ID}/close", json={"outcome": "done"}
        )).status_code == 409
        assert (await client.delete(f"{archived}/{LOOP_ID}")).status_code == 409

    _exercise(monkeypatch, tmp_path, calls, check)
    assert ("close", LOOP_ID, "dropped", "She replied.") in calls
    assert ("delete", LOOP_ID) in calls
    # A malformed ID never reaches the database.
    assert not any("not-a-uuid" in call for call in calls)


def test_the_focus_lists_what_the_project_is_about(monkeypatch, tmp_path):
    calls = []

    async def check(client):
        focus = await client.get("/v1/projects/project-2/focus")
        assert focus.status_code == 200
        assert focus.json() == {"entities": [
            {"entity_id": 7, "name": "Sarah Okafor", "topic": "People", "score": 2.346},
        ]}
        assert (await client.get("/v1/projects/project-9/focus")).status_code == 404

    _exercise(monkeypatch, tmp_path, calls, check)
    assert ("salience", "ada", "project-2") in calls
