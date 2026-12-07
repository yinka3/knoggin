import asyncio
from types import SimpleNamespace

import httpx

from app import create_app


def test_wiping_an_agents_brain_reports_what_was_forgotten(monkeypatch, tmp_path):
    wiped = []

    class Agents:
        async def wipe_brain(self, agent_id):
            wiped.append(agent_id)
            return {"items": 3, "question_examples": 2, "snapshots": 1} if agent_id == "a1" else None

    async def start(**_kwargs):
        async def shutdown():
            pass
        return SimpleNamespace(agent_manager=Agents(), shutdown=shutdown)

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    app = create_app(user_name="ada", config_dir=tmp_path)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                done = await client.delete("/v1/agents/a1/brain")
                assert done.status_code == 200
                assert done.json() == {
                    "agent_id": "a1", "wiped": True,
                    "deleted": {"items": 3, "question_examples": 2, "snapshots": 1},
                }
                missing = await client.delete("/v1/agents/nobody/brain")
                assert missing.status_code == 404

    asyncio.run(exercise())
    assert wiped == ["a1", "nobody"]
