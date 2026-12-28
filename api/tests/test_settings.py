import asyncio
from types import SimpleNamespace

import httpx
import pytest
import yaml

from app import create_app
from common.conf.manager import ConfigManager


@pytest.fixture
def settings_app(monkeypatch, tmp_path):
    monkeypatch.setattr(ConfigManager, "_instance", None)
    manager = ConfigManager(tmp_path)
    startup = manager.config

    async def start(*, user_name, config_dir):
        assert user_name == "local"
        assert config_dir == tmp_path

        async def shutdown():
            pass

        return SimpleNamespace(
            config_manager=manager,
            startup_config=startup,
            shutdown=shutdown,
        )

    monkeypatch.setattr("app.ApplicationRuntime.start", start)
    return create_app(user_name="local", config_dir=tmp_path), manager


def secret_not_saved(manager):
    return "test-private-api-key" not in manager.config_file.read_text()


def test_intake_and_notebook_limits_are_editable_through_settings(settings_app):
    app, _manager = settings_app

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                changed = await client.patch("/v1/settings/developer_settings", json={
                    "documents": {
                        "max_staged_folder_bytes": 1_000_000,
                        "max_active_folder_intakes": 3,
                        "folder_intake_idle_seconds": 900,
                        "max_source_batch_items": 30,
                    },
                    "limits": {"max_notebook_render_tokens": 12_000},
                    "run_events": {"max_buffered_events": 500},
                })
                assert changed.status_code == 200
                settings = (await client.get("/v1/settings")).json()["settings"]["developer_settings"]
                assert settings["documents"]["max_staged_folder_bytes"] == 1_000_000
                assert settings["documents"]["max_active_folder_intakes"] == 3
                assert settings["documents"]["folder_intake_idle_seconds"] == 900
                assert settings["documents"]["max_source_batch_items"] == 30
                assert settings["limits"]["max_notebook_render_tokens"] == 12_000
                assert settings["run_events"]["max_buffered_events"] == 500

    asyncio.run(exercise())


def test_settings_http_round_trip_redacts_secrets_and_reports_restart(
    settings_app, monkeypatch
):
    app, manager = settings_app

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                initial = await client.get("/v1/settings")
                assert initial.status_code == 200
                assert initial.json()["settings"]["llm"]["base_url"] is None
                assert initial.json()["settings"]["llm"]["base_url_override"] is None
                assert initial.json()["settings"]["llm"]["utility_model"] is None
                assert (
                    initial.json()["settings"]["jev"]["shutdown_timeout_seconds"] == 5
                )
                assert initial.json()["settings"]["jev"]["identity_mode"] == "disabled"

                updated = await client.patch(
                    "/v1/settings/developer_settings",
                    json={"documents": {"rerank_enabled": False}},
                )
                assert updated.status_code == 200
                assert updated.json()["status"]["restart_required_fields"] == [
                    "developer_settings.documents.rerank_enabled"
                ]
                assert updated.json()["status"]["fully_applied"] is False

                llm = await client.patch(
                    "/v1/settings/llm", json={"base_url": "https://example.test/v1"}
                )
                assert llm.status_code == 200
                thinking = await client.patch(
                    "/v1/settings/llm", json={"thinking": "provider_default"}
                )
                assert thinking.status_code == 200
                warned = (await client.get("/v1/settings")).json()["settings"]["llm"]
                assert "slower" in warned["thinking_warning"]
                # The override decides the warning: OpenRouter has no local slowdown.
                monkeypatch.setenv("KNOGGIN_LLM_BASE_URL", "https://openrouter.ai/api/v1")
                overridden = (await client.get("/v1/settings")).json()["settings"]["llm"]
                assert overridden["base_url"] == "https://example.test/v1"
                assert overridden["base_url_override"] == "https://openrouter.ai/api/v1"
                assert overridden["thinking_warning"] is None
                monkeypatch.delenv("KNOGGIN_LLM_BASE_URL")
                await client.patch("/v1/settings/llm", json={"thinking": "planning_only"})
                small = await client.patch("/v1/settings/llm", json={"utility_model": "gemma4:e4b"})
                assert small.status_code == 200
                assert (await client.get("/v1/settings")).json()["settings"]["llm"][
                    "utility_model"
                ] == "gemma4:e4b"
                second = await client.patch("/v1/settings/llm", json={
                    "second_server_url": "http://gpu-box:11434/v1", "utility_server": "second",
                })
                assert second.status_code == 200
                view = (await client.get("/v1/settings")).json()["settings"]["llm"]
                assert view["second_server_url"] == "http://gpu-box:11434/v1"
                assert view["utility_server"] == "second" and view["agent_server"] == "base"
                assert view["second_server_api_key_configured"] is False
                # Empty, the utility model is the extraction model, which runs at base_url.
                both = await client.patch("/v1/settings/llm", json={"utility_model": ""})
                assert both.status_code == 422
                await client.patch("/v1/settings/llm", json={
                    "utility_model": "", "utility_server": "base", "second_server_url": "",
                })
                assert manager.config.llm.utility_model is None
                assert manager.config.llm.second_server_url is None
                jev = await client.patch(
                    "/v1/settings/jev", json={"shutdown_timeout_seconds": 8}
                )
                assert jev.status_code == 200

                secret = "test-private-api-key"
                # Credentials are environment-only; there is no route to save one.
                removed = await client.put(
                    "/v1/settings/llm/secrets/api_key", json={"value": secret}
                )
                assert removed.status_code == 404
                monkeypatch.setenv("OPENROUTER_API_KEY", secret)
                visible = await client.get("/v1/settings")
                # base_url is example.test: the OpenRouter key is not its key.
                assert visible.json()["settings"]["llm"]["api_key_configured"] is False
                assert (
                    visible.json()["settings"]["llm"]["api_key_variable"]
                    == "LLM_SERVER_API_KEY"
                )
                monkeypatch.setenv("LLM_SERVER_API_KEY", "test-server-key")
                visible = await client.get("/v1/settings")
                assert visible.json()["settings"]["llm"]["api_key_configured"] is True
                monkeypatch.delenv("LLM_SERVER_API_KEY")
                assert (
                    visible.json()["settings"]["llm"]["base_url"]
                    == "https://example.test/v1"
                )
                assert (
                    visible.json()["settings"]["jev"]["shutdown_timeout_seconds"] == 8
                )
                assert secret not in visible.text

                before = manager.config.model_dump()
                saved_before = manager.config_file.read_text()
                rejected = await client.patch(
                    "/v1/settings/llm", json={"api_key": secret}
                )
                assert rejected.status_code == 422
                assert secret not in rejected.text
                invalid = await client.patch(
                    "/v1/settings/jev", json={"shutdown_timeout_seconds": -1}
                )
                assert invalid.status_code == 422
                unknown = await client.patch(
                    "/v1/settings/llm", json={"nonexistent_field": "x"}
                )
                assert unknown.status_code == 422
                assert manager.config.model_dump() == before
                assert manager.config_file.read_text() == saved_before

                monkeypatch.delenv("OPENROUTER_API_KEY")
                assert (await client.get("/v1/settings")).json()["settings"]["llm"][
                    "api_key_configured"
                ] is False
                assert (await client.post("/v1/settings/reload")).status_code == 200
                assert (
                    await client.post("/v1/settings/retry-applies")
                ).status_code == 200

    asyncio.run(exercise())
    persisted = yaml.safe_load(manager.config_file.read_text())
    assert persisted["developer_settings"]["documents"]["rerank_enabled"] is False
    assert persisted["llm"]["base_url"] == "https://example.test/v1"
    assert "api_key" not in persisted["llm"]
    assert secret_not_saved(manager)


def test_failed_settings_write_does_not_activate(settings_app, monkeypatch):
    app, manager = settings_app
    before = manager.config.model_dump()
    monkeypatch.setattr(manager, "_persist_config", lambda _candidate: False)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.patch(
                    "/v1/settings/llm", json={"agent_model": "new-model"}
                )
                assert response.status_code == 503
                assert response.json()["error"]["code"] == "settings_write_failed"
                manager.config_file.write_text("llm: [invalid]\n")
                reload_response = await client.post("/v1/settings/reload")
                assert reload_response.status_code == 422

    asyncio.run(exercise())
    assert manager.config.model_dump() == before


def test_model_server_check_tests_saved_or_unsaved_settings(settings_app, monkeypatch):
    app, manager = settings_app
    seen = []

    async def fake_check(settings):
        seen.append(settings)
        return {"ok": True, "message": "Connected", "base_url": settings.base_url}

    monkeypatch.setattr("routes.settings.check_model_server", fake_check)

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                saved = await client.post("/v1/settings/llm/check")
                assert saved.status_code == 200 and saved.json()["ok"] is True
                assert seen[-1].agent_model == manager.config.llm.agent_model

                unsaved = await client.post(
                    "/v1/settings/llm/check",
                    json={"base_url": "http://10.0.0.5:11434/v1", "agent_model": "qwen3:14b"},
                )
                assert unsaved.json()["base_url"] == "http://10.0.0.5:11434/v1"
                assert seen[-1].agent_model == "qwen3:14b"
                await client.post("/v1/settings/llm/check", json={"utility_model": "gemma4:e4b"})
                assert seen[-1].utility_model == "gemma4:e4b"
                assert manager.config.llm.base_url is None  # nothing was saved

                for body in ({"api_key": "x"}, ["base_url"], {"request_timeout_seconds": -1}):
                    rejected = await client.post("/v1/settings/llm/check", json=body)
                    assert rejected.status_code == 422

    asyncio.run(exercise())


def test_timezone_is_editable_and_reports_the_zone_in_use(settings_app, monkeypatch):
    from common.utils.time_utils import machine_zone

    app, manager = settings_app
    monkeypatch.setenv("TZ", "Asia/Tokyo")
    machine_zone.cache_clear()

    async def exercise():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                initial = (await client.get("/v1/settings")).json()["settings"]
                assert initial["timezone"] is None
                assert initial["effective_timezone"] == "Asia/Tokyo"

                saved = await client.patch("/v1/settings/timezone", json="America/New_York")
                assert saved.status_code == 200
                settings = (await client.get("/v1/settings")).json()["settings"]
                assert settings["timezone"] == settings["effective_timezone"] == "America/New_York"
                assert yaml.safe_load(manager.config_file.read_text())["timezone"] == "America/New_York"

                unknown = await client.patch("/v1/settings/timezone", json="Mars/Olympus_Mons")
                assert unknown.status_code == 422
                not_a_name = await client.patch("/v1/settings/timezone", json={"zone": "UTC"})
                assert not_a_name.status_code == 422

                cleared = await client.patch("/v1/settings/timezone", json="")
                assert cleared.status_code == 200
                assert (await client.get("/v1/settings")).json()["settings"]["timezone"] is None

    try:
        asyncio.run(exercise())
    finally:
        machine_zone.cache_clear()
