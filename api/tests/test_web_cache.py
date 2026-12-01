import asyncio
from types import SimpleNamespace

import httpx

from app import create_app


def test_clearing_the_web_cache_deletes_only_the_owned_projects_pages(monkeypatch, tmp_path):
    status = {"project-1": "active", "project-2": "archived"}
    executed = []

    class Postgres:
        async def execute(self, query, params):
            executed.append((query, params))
            return 3

    class Projects:
        async def get_project(self, project_id):
            return {"status": status[project_id]} if project_id in status else None

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(
            projects=Projects(),
            shutdown=shutdown,
            resources=SimpleNamespace(postgres=Postgres()),
            sessions=SimpleNamespace(user_name="ada"),
        )

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                cleared = await client.delete("/v1/projects/project-1/web-cache")
                assert cleared.status_code == 200
                assert cleared.json() == {"deleted": 3}
                archived = await client.delete("/v1/projects/project-2/web-cache")
                assert archived.status_code == 409
                missing = await client.delete("/v1/projects/project-9/web-cache")
                assert missing.status_code == 404

    asyncio.run(exercise())

    [(query, params)] = executed
    assert "DELETE FROM public.web_page_cache" in query
    assert params == {"project_id": "project-1", "user_name": "ada"}
