import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import UUID

import httpx

from app import create_app
from core.knowledge.context.models import ContextRevisionConflictError, ContextWindowActiveError
from core.knowledge.context.projection import ContextRestorePlan

OLD, CURRENT, NEW = UUID(int=1), UUID(int=2), UUID(int=3)


def _block(number, markdown, section_key="current_state"):
    return SimpleNamespace(
        block_id=UUID(int=100 + number), section_key=section_key,
        assertion_kind="agent_derived", markdown=markdown,
    )


def _app(monkeypatch, tmp_path, *, processor, status="active"):
    leases = set()

    class Store:
        async def list_project_context_revisions(self, **request):
            assert request["user_name"] == "ada" and request["project_id"] == "p1"
            rows = [
                {"revision_id": CURRENT, "revision_number": 2, "parent_revision_id": OLD,
                 "change": "user_note", "edit_summary": "User note add", "maintained": False,
                 "block_count": 2, "is_current": True,
                 "created_at": datetime(2026, 12, 28, tzinfo=UTC)},
                {"revision_id": OLD, "revision_number": 1, "parent_revision_id": None,
                 "change": "conversation", "edit_summary": "", "maintained": False,
                 "block_count": 3, "is_current": False,
                 "created_at": datetime(2026, 12, 27, tzinfo=UTC)},
            ]
            before = request["before_number"]
            rows = [row for row in rows if before is None or row["revision_number"] < before]
            return rows[: request["limit"]]

        async def get_project_context_snapshot(self, revision_id, **scope):
            if revision_id != str(OLD):
                return None
            return SimpleNamespace(
                revision_id=OLD, revision_number=1, edit_summary="",
                blocks=[_block(1, "Lives in Boston."), _block(2, "Likes green tea.")],
            )

        async def get_project_context_forgotten_block_reasons(self, block_ids, **scope):
            return {UUID(int=102): "forgotten"} if UUID(int=102) in block_ids else {}

    class Projects:
        async def get_project(self, project_id):
            return {"status": status} if project_id == "p1" else None

        async def acquire_project_for_session(self, project_id, lease_id):
            leases.add(lease_id)
            return SimpleNamespace(
                project_semantic_processor=processor, signal_semantic_work=lambda: True,
            )

        async def release_project_for_session(self, project_id, lease_id, **_options):
            leases.remove(lease_id)

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(
            projects=Projects(), resources=SimpleNamespace(knowledge_store=Store()),
            sessions=SimpleNamespace(user_name="ada"), shutdown=shutdown,
        )

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    return create_app(user_name="ada", config_dir=tmp_path), leases


def _run(app, exercise):
    async def main():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                await exercise(client)
    asyncio.run(main())


PLAN = ContextRestorePlan(
    current_revision_id=CURRENT,
    target=SimpleNamespace(revision_id=OLD, revision_number=1),
    blocks=(_block(1, "Lives in Boston."), _block(4, "Prefers short answers.")),
    restored=(_block(1, "Lives in Boston."),),
    removed=(_block(3, "Lives in Denver."),),
    kept=1,
    left_out=((_block(2, "Likes green tea."), "forgotten"),
              (_block(5, "Run a marathon.", "goals"), "section_removed")),
)


class Processor:
    def __init__(self):
        self.restores = []

    async def preview_context_restore(self, **request):
        if request["revision_id"] != OLD:
            raise FileNotFoundError("missing")
        return PLAN

    async def restore_context_revision(self, **request):
        self.restores.append(request)
        if request["expected_revision_id"] != CURRENT:
            raise ContextRevisionConflictError("stale")
        if len(self.restores) > 2:
            raise ContextWindowActiveError("busy")
        return SimpleNamespace(revision_id=NEW), PLAN


def test_history_lists_revisions_and_hides_forgotten_words(monkeypatch, tmp_path):
    app, _ = _app(monkeypatch, tmp_path, processor=Processor(), status="archived")

    async def exercise(client):
        listed = await client.get("/v1/projects/p1/context/revisions", params={"limit": 1})
        assert listed.status_code == 200
        body = listed.json()
        assert body["revisions"] == [{
            "revision_id": str(CURRENT), "revision_number": 2,
            "parent_revision_id": str(OLD), "change": "user_note",
            "edit_summary": "User note add", "maintained": False, "block_count": 2,
            "current": True, "created_at": "2026-12-28T00:00:00+00:00",
        }]
        assert body["next_before"] == 2
        page = await client.get(
            "/v1/projects/p1/context/revisions", params={"before": body["next_before"]}
        )
        assert [row["revision_number"] for row in page.json()["revisions"]] == [1]
        assert page.json()["next_before"] is None
        bad = await client.get("/v1/projects/p1/context/revisions", params={"limit": 0})
        assert bad.status_code == 422

        detail = await client.get(f"/v1/projects/p1/context/revisions/{OLD}")
        assert detail.status_code == 200
        assert [(block["markdown"], block["hidden"]) for block in detail.json()["blocks"]] == [
            ("Lives in Boston.", None), (None, "forgotten"),
        ]
        for missing in (str(NEW), "not-a-uuid"):
            gone = await client.get(f"/v1/projects/p1/context/revisions/{missing}")
            assert gone.status_code == 404
            assert gone.json()["error"]["code"] == "context_revision_not_found"
        # History reads work on an archived project, but restoring does not.
        archived = await client.get(f"/v1/projects/p1/context/revisions/{OLD}/restore")
        assert archived.json()["error"]["code"] == "project_archived"
        unknown = await client.get("/v1/projects/p2/context/revisions")
        assert unknown.status_code == 404

    _run(app, exercise)


def test_restore_previews_then_applies_against_the_current_revision(monkeypatch, tmp_path):
    processor = Processor()
    app, leases = _app(monkeypatch, tmp_path, processor=processor)
    url = f"/v1/projects/p1/context/revisions/{OLD}/restore"

    async def exercise(client):
        preview = await client.get(url)
        assert preview.status_code == 200
        body = preview.json()
        assert body["current_revision_id"] == str(CURRENT)
        assert body["changes"] is True and body["kept"] == 1
        assert [block["markdown"] for block in body["restored"]] == ["Lives in Boston."]
        assert [block["markdown"] for block in body["removed"]] == ["Lives in Denver."]
        # A forgotten block's words stay out; a dropped section's do not.
        assert [(block["reason"], block["markdown"]) for block in body["left_out"]] == [
            ("forgotten", None), ("section_removed", "Run a marathon."),
        ]
        missing = await client.get(f"/v1/projects/p1/context/revisions/{NEW}/restore")
        assert missing.status_code == 404

        invalid = await client.post(url, json={})
        assert invalid.json()["error"]["code"] == "invalid_restore"
        stale = await client.post(url, json={"expected_revision_id": str(OLD)})
        assert stale.status_code == 409
        assert stale.json()["error"]["code"] == "context_conflict"
        applied = await client.post(url, json={"expected_revision_id": str(CURRENT)})
        assert applied.status_code == 200
        assert applied.json()["committed_revision_id"] == str(NEW)
        busy = await client.post(url, json={"expected_revision_id": str(CURRENT)})
        assert busy.status_code == 409
        assert busy.json()["error"]["code"] == "memory_update_running"
        assert not leases

    _run(app, exercise)
    assert processor.restores[1] == {
        "user_name": "ada", "project_id": "p1",
        "revision_id": OLD, "expected_revision_id": CURRENT,
    }
