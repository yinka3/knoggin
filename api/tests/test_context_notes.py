import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import UUID

import httpx

from app import create_app
from core.knowledge.context.models import ContextRevisionConflictError


async def _no_proposals(project_id):
    return []


def _proposal_review(review_id, block_id, markdown, status="open"):
    from core.knowledge.maintenance.maintenance_reviews import ContextNoteChangePlan

    return SimpleNamespace(
        review_id=review_id, status=status,
        proposed_plan=ContextNoteChangePlan(
            block_id=block_id, section_key="current_state", markdown=markdown,
        ),
        expected_state={"current_markdown": "I water every morning."},
        evidence_refs=[SimpleNamespace(kind="context_block", identifier=str(block_id)),
                       SimpleNamespace(kind="message", identifier="10")],
        created_at=datetime(2026, 12, 28, tzinfo=timezone.utc),
    )


def test_a_note_proposal_can_be_accepted_or_declined(monkeypatch, tmp_path):
    revision_id, note_id, gone_id = UUID(int=1), UUID(int=2), UUID(int=4)
    reviews = {
        "accept": _proposal_review("accept", note_id, "I water in the evening."),
        "decline": _proposal_review("decline", note_id, None),
        "gone": _proposal_review("gone", gone_id, "About a deleted note."),
        "done": _proposal_review("done", note_id, "Old.", status="applied"),
    }
    changes, closed = [], []

    class Store:
        async def get_current_project_context_revision(self, **scope):
            return SimpleNamespace(revision_id=revision_id)

        async def get_project_context_snapshot(self, requested_id, **scope):
            return SimpleNamespace(blocks=[SimpleNamespace(
                block_id=note_id, section_key="current_state",
                markdown="I water every morning.", assertion_kind="human_asserted",
            )])

    class Processor:
        async def change_user_note(self, **change):
            changes.append(change)

    class Maintenance:
        async def list_context_note_proposals(self, project_id):
            return [review for review in reviews.values() if review.status == "open"]

        async def get_context_note_proposal(self, project_id, review_id):
            return reviews.get(review_id)

        async def close_context_note_proposal(self, project_id, review_id, *, status, reason):
            closed.append((review_id, status))
            reviews[review_id].status = status

    class Projects:
        maintenance_service = Maintenance()

        async def get_project(self, project_id):
            return {"status": "active"}

        async def acquire_project_for_session(self, project_id, lease_id):
            return SimpleNamespace(
                project_semantic_processor=Processor(), signal_semantic_work=lambda: True,
            )

        async def release_project_for_session(self, project_id, lease_id, **_options):
            pass

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(
            projects=Projects(), resources=SimpleNamespace(knowledge_store=Store()),
            sessions=SimpleNamespace(user_name="ada"), shutdown=shutdown,
        )

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                read = (await client.get("/v1/projects/p1/context/user-notes")).json()
                # A proposal for a note that changed since is not shown.
                assert [item["review_id"] for item in read["proposals"]] == ["accept", "decline"]
                assert read["proposals"][0] == {
                    "review_id": "accept", "block_id": str(note_id), "change": "replace",
                    "section_key": "current_state", "markdown": "I water in the evening.",
                    "current_markdown": "I water every morning.", "message_ids": [10],
                    "created_at": "2026-12-28T00:00:00+00:00",
                }
                base = "/v1/projects/p1/context/note-proposals"
                accepted = await client.post(f"{base}/accept/accept")
                assert accepted.status_code == 200
                assert [item["review_id"] for item in accepted.json()["proposals"]] == ["decline"]
                declined = await client.post(f"{base}/decline/decline")
                assert declined.status_code == 200 and declined.json()["proposals"] == []
                stale = await client.post(f"{base}/gone/accept")
                assert stale.json()["error"]["code"] == "note_changed"
                done = await client.post(f"{base}/done/accept")
                assert done.status_code == 409
                assert done.json()["error"]["proposal_status"] == "applied"
                missing = await client.post(f"{base}/nope/decline")
                assert missing.status_code == 404

    asyncio.run(exercise())
    assert changes == [{
        "user_name": "ada", "project_id": "p1", "expected_revision_id": revision_id,
        "operation": "replace", "block_id": note_id, "section_key": "current_state",
        "markdown": "I water in the evening.",
    }]
    assert closed == [("accept", "applied"), ("decline", "dismissed"), ("gone", "stale")]


def test_context_notes_read_archived_and_write_with_expected_revision(monkeypatch, tmp_path):
    revision_id = UUID(int=1)
    note_id = UUID(int=2)
    calls = []
    leases = set()

    class Store:
        async def get_current_project_context_revision(self, **scope):
            assert scope == {"user_name": "ada", "project_id": "p1"}
            return SimpleNamespace(revision_id=revision_id)

        async def get_project_context_snapshot(self, requested_id, **scope):
            assert requested_id == str(revision_id)
            return SimpleNamespace(blocks=[SimpleNamespace(
                block_id=note_id, section_key="preferences",
                markdown="Keep sources", assertion_kind="human_asserted",
            ), SimpleNamespace(
                block_id=UUID(int=3), section_key="current_state",
                markdown="Internal", assertion_kind="agent_derived",
            )])

    class Processor:
        async def change_user_note(self, **change):
            assert leases
            calls.append(change)
            if change["expected_revision_id"] != revision_id:
                raise ContextRevisionConflictError("stale")

    class Projects:
        status = "archived"

        async def get_project(self, project_id):
            return {"status": self.status} if project_id == "p1" else None

        async def acquire_project_for_session(self, project_id, lease_id):
            leases.add(lease_id)
            return SimpleNamespace(
                project_semantic_processor=Processor(),
                signal_semantic_work=lambda: True,
            )

        async def release_project_for_session(self, project_id, lease_id, **_options):
            leases.remove(lease_id)

        maintenance_service = SimpleNamespace(list_context_note_proposals=_no_proposals)

    projects = Projects()

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(
            projects=projects, resources=SimpleNamespace(knowledge_store=Store()),
            sessions=SimpleNamespace(user_name="ada"), shutdown=shutdown,
        )

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                url = "/v1/projects/p1/context/user-notes"
                read = await client.get(url)
                assert read.status_code == 200
                assert read.json() == {"revision_id": str(revision_id), "notes": [{
                    "block_id": str(note_id), "section_key": "preferences",
                    "markdown": "Keep sources",
                }], "proposals": []}
                blocked = await client.post(url, json={
                    "expected_revision_id": str(revision_id),
                    "section_key": "preferences", "markdown": "New note",
                })
                assert blocked.status_code == 409
                projects.status = "active"
                stale = await client.post(url, json={
                    "expected_revision_id": str(UUID(int=9)),
                    "section_key": "preferences", "markdown": "Stale note",
                })
                assert stale.status_code == 409
                created = await client.post(url, json={
                    "expected_revision_id": str(revision_id),
                    "section_key": "preferences", "markdown": "New note",
                })
                assert created.status_code == 201
                assert not leases

    asyncio.run(exercise())
    assert calls[-1]["operation"] == "add"
    assert calls[-1]["expected_revision_id"] == revision_id


def test_context_local_edits_can_be_reviewed_and_discarded(monkeypatch, tmp_path):
    from core.knowledge.context.models import ContextProjectionConflictError

    local_hash = "a" * 64
    discards = []

    class Processor:
        def read_context_file(self):
            return "my stale edit", local_hash

        async def discard_context_edits(self, **request):
            discards.append(request)
            if request["expected_file_hash"] != local_hash:
                raise ContextProjectionConflictError("changed")
            return "my stale edit"

    class Projects:
        async def get_project(self, project_id):
            return {"status": "active"} if project_id == "p1" else None

        async def acquire_project_for_session(self, project_id, lease_id):
            return SimpleNamespace(
                project_semantic_processor=Processor(),
                signal_semantic_work=lambda: True,
            )

        async def release_project_for_session(self, project_id, lease_id, **_options):
            pass

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(
            projects=Projects(), resources=SimpleNamespace(knowledge_store=None),
            sessions=SimpleNamespace(user_name="ada"), shutdown=shutdown,
        )

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                local = await client.get("/v1/projects/p1/context/local-file")
                assert local.json() == {"content": "my stale edit", "content_hash": local_hash}
                url = "/v1/projects/p1/context/discard-local-edits"
                stale = await client.post(url, json={"expected_file_hash": "b" * 64})
                assert stale.status_code == 409
                discarded = await client.post(url, json={"expected_file_hash": local_hash})
                assert discarded.status_code == 200
                assert discarded.json() == {"discarded_content": "my stale edit"}

    asyncio.run(exercise())
    assert discards[-1] == {
        "user_name": "ada", "project_id": "p1", "expected_file_hash": local_hash,
    }
