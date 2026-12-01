import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import UUID

import httpx

from app import create_app
from common.schema.artifacts import ArtifactReference
from common.schema.source.references import SourceConsulted

ARTIFACT_ID = "00000000-0000-0000-0000-000000000501"


def test_an_artifact_lists_the_sources_of_the_answer_that_built_it(monkeypatch, tmp_path):
    source_calls = []
    artifact = ArtifactReference(
        artifact_id=UUID(ARTIFACT_ID), project_id="project-1", session_id="session-1",
        originating_message_id=42, kind="research_report", title="Report",
        status="complete", current_revision=1,
        created_at=datetime(2026, 12, 1, tzinfo=timezone.utc),
        updated_at=datetime(2026, 12, 1, tzinfo=timezone.utc),
    )

    class Store:
        async def get_project_artifact(self, artifact_id, *, user_name, project_id, session_id):
            return artifact if artifact_id == ARTIFACT_ID else None

        async def get_message_source_refs(self, message_id, **scope):
            source_calls.append((message_id, scope))
            return [SourceConsulted(
                source_kind="web_page", canonical_url="https://example.com/page",
                locator={"kind": "text_lines", "start_line": 1, "end_line": 2},
                excerpt="The page said so.", source_status="available",
                contributing_message_id=42,
            )]

    class Projects:
        async def get_project(self, project_id):
            return {"status": "active"} if project_id == "project-1" else None

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(
            projects=Projects(), shutdown=shutdown,
            resources=SimpleNamespace(knowledge_store=Store()),
            sessions=SimpleNamespace(user_name="ada"),
        )

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                found = await client.get(f"/v1/projects/project-1/artifacts/{ARTIFACT_ID}")
                assert found.status_code == 200
                body = found.json()
                assert body["title"] == "Report"
                assert [source["canonical_url"] for source in body["sources"]] == [
                    "https://example.com/page"
                ]
                missing = await client.get(
                    "/v1/projects/project-1/artifacts/00000000-0000-0000-0000-000000000502"
                )
                assert missing.status_code == 404

    asyncio.run(exercise())

    assert source_calls == [(
        42, {"user_name": "ada", "project_id": "project-1", "session_id": "session-1"},
    )]
