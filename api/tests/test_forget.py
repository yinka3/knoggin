import asyncio
from types import SimpleNamespace
from uuid import uuid4

import httpx

from app import create_app


def test_forget_route_forgets_now_and_reports_what_went(monkeypatch, tmp_path):
    calls = []
    block = uuid4()
    forget_id = uuid4()

    class Maintenance:
        async def forget(self, project_id, **chosen):
            calls.append((project_id, chosen))
            if chosen["values"] == ("nothing here",):
                return None
            if chosen["block_ids"] == (block,) and not chosen["values"]:
                raise LookupError("Context block not found in current Context")
            return SimpleNamespace(forget_id=forget_id, message_ids=(1, 2), block_ids=(block,))

    class Projects:
        maintenance_service = Maintenance()

        async def get_project(self, project_id):
            return {"p1": {"status": "active"}, "old": {"status": "archived"}}.get(project_id)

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
                url = "/v1/projects/p1/forget"
                done = await client.post(url, json={"values": [" my   diagnosis "]})
                assert done.status_code == 200
                assert done.json() == {"forget_id": str(forget_id), "message_ids": [1, 2],
                                       "block_ids": [str(block)]}

                none = await client.post(url, json={"values": ["nothing here"]})
                assert none.json() == {"forget_id": None, "message_ids": [], "block_ids": []}

                gone = await client.post(url, json={"block_ids": [str(block)]})
                assert gone.status_code == 404
                assert gone.json()["error"]["code"] == "context_block_not_found"

                for bad in ({}, {"values": ["ab"]}, {"values": "lupus"},
                            {"message_ids": ["x"]}, {"other": 1}):
                    response = await client.post(url, json=bad)
                    assert response.status_code == 422, bad
                assert (await client.post("/v1/projects/missing/forget",
                                          json={"values": ["lupus"]})).status_code == 404
                assert (await client.post("/v1/projects/old/forget",
                                          json={"values": ["lupus"]})).status_code == 409

    asyncio.run(exercise())
    assert calls[0] == ("p1", {"values": ("my diagnosis",), "message_ids": (), "block_ids": ()})
    assert len(calls) == 3
