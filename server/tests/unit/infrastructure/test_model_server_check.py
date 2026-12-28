import json

import httpx
import pytest

from common.schema.settings import LLMSettings
from infrastructure.model_server_check import check_model_server

pytestmark = [pytest.mark.unit, pytest.mark.no_network]

OLLAMA = "http://10.0.0.5:11434/v1"
MODELS = {"agent_model": "qwen3:14b", "extraction_model": "qwen3:8b", "merge_model": "qwen3:14b"}


@pytest.fixture(autouse=True)
def keys(monkeypatch):
    for name in (
        "OPENROUTER_API_KEY", "LLM_SERVER_API_KEY", "SECOND_SERVER_API_KEY", "KNOGGIN_LLM_BASE_URL",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr("common.credential_store._path", lambda: None)


def server(*, models=("qwen3:14b", "qwen3:8b"), status=200, loaded=None, ollama=True, seen=None,
           key_status=200):
    def respond(request):
        if seen is not None:
            seen.append((request.url.path, request.headers.get("authorization")))
        path = request.url.path
        if path.endswith("/v1/models"):
            if status != 200:
                return httpx.Response(status, json={"error": "no"})
            return httpx.Response(200, json={"object": "list", "data": [
                {"id": name, "context_length": 131_072} if not ollama else {"id": name}
                for name in models
            ]})
        if path == "/api/ps" and ollama:
            return httpx.Response(200, json={"models": [
                {"name": name, "model": name, "context_length": size}
                for name, size in (loaded or {}).items()
            ]})
        if path.endswith("/v1/key"):
            return httpx.Response(key_status, json={"data": {}})
        return httpx.Response(404, json={"error": "not found"})

    return httpx.MockTransport(respond)


async def test_a_working_ollama_with_every_model(monkeypatch):
    result = await check_model_server(
        LLMSettings(base_url=OLLAMA, **MODELS),
        transport=server(loaded={"qwen3:14b": 65_536}),
    )
    assert result["ok"] is True and result["reachable"] is True
    assert result["server"] == "ollama"
    assert result["key"] == {"variable": "LLM_SERVER_API_KEY", "configured": False, "refused": None}
    agent, extraction, merge = result["models"]
    assert agent["found"] and agent["context_tokens"] == 65_536 and agent["note"] is None
    assert extraction["context_tokens"] is None  # not loaded yet
    assert "once the model is loaded" in extraction["note"]
    assert "all chosen models are available" in result["message"]


async def test_missing_models_and_small_contexts_are_named():
    result = await check_model_server(
        LLMSettings(base_url=OLLAMA, **{**MODELS, "extraction_model": "qwen3:4b"}),
        transport=server(loaded={"qwen3:14b": 2_048}),
    )
    assert result["ok"] is False
    assert result["message"] == "Not on this server: qwen3:4b. Pull it with `ollama pull`."
    assert "2,048 tokens" in result["models"][0]["note"]
    assert "OLLAMA_CONTEXT_LENGTH" in result["models"][0]["note"]


async def test_bare_ollama_names_match_latest():
    result = await check_model_server(
        LLMSettings(base_url=OLLAMA, agent_model="llama3.1", extraction_model="llama3.1",
                    merge_model="llama3.1"),
        transport=server(models=("llama3.1:latest",)),
    )
    assert result["ok"] is True


async def test_an_unreachable_server_says_so():
    def refuse(request):
        raise httpx.ConnectError("refused", request=request)

    result = await check_model_server(
        LLMSettings(base_url=OLLAMA, **MODELS), transport=httpx.MockTransport(refuse)
    )
    assert result["ok"] is False and result["reachable"] is False
    assert "Could not connect" in result["message"]


async def test_a_refused_key_names_the_variable(monkeypatch):
    result = await check_model_server(
        LLMSettings(base_url=OLLAMA, **MODELS), transport=server(status=401)
    )
    assert result["message"] == "The server needs a key; set LLM_SERVER_API_KEY"
    monkeypatch.setenv("LLM_SERVER_API_KEY", "wrong")
    result = await check_model_server(
        LLMSettings(base_url=OLLAMA, **MODELS), transport=server(status=403)
    )
    assert result["key"]["refused"] is True
    assert result["message"] == "The server refused the key in LLM_SERVER_API_KEY"



async def test_a_chosen_utility_model_is_checked_and_an_empty_one_is_not():
    # Empty, the extraction model does its jobs, so there is nothing else to find.
    assert [m["role"] for m in (await check_model_server(
        LLMSettings(base_url=OLLAMA, **MODELS), transport=server()
    ))["models"]] == ["agent_model", "extraction_model", "merge_model"]

    result = await check_model_server(
        LLMSettings(base_url=OLLAMA, utility_model="gemma4:e4b", **MODELS), transport=server()
    )
    assert result["models"][-1] == {
        "role": "utility_model", "name": "gemma4:e4b", "found": False,
        "context_tokens": None, "note": None,
    }
    assert result["ok"] is False
    assert "Not on this server: gemma4:e4b" in result["message"]


async def test_each_server_is_checked_for_the_roles_that_run_on_it(monkeypatch):
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-openrouter")
    gpu = "http://gpu-box:11434/v1"
    openrouter = server(
        models=("google/gemini-3-flash-preview", "anthropic/claude-haiku-5.5"), ollama=False
    )
    ollama = server(models=("qwen3:8b", "gemma4:e4b"), loaded={"qwen3:8b": 32_768})

    def either(request):
        return (ollama if request.url.host == "gpu-box" else openrouter).handle_request(request)

    async def check(utility_model):
        return await check_model_server(
            LLMSettings(
                second_server_url=gpu, extraction_model="qwen3:8b", extraction_server="second",
                utility_model=utility_model, utility_server="second",
            ),
            transport=httpx.MockTransport(either),
        )

    result = await check("gemma4:e4b")
    assert result["ok"] is True
    assert [m["role"] for m in result["models"]] == ["agent_model", "merge_model"]
    second = result["second_server"]
    assert second["server"] == "ollama" and second["base_url"] == gpu
    assert second["key"] == {"variable": "SECOND_SERVER_API_KEY", "configured": False, "refused": None}
    assert [(m["role"], m["name"]) for m in second["models"]] == [
        ("extraction_model", "qwen3:8b"), ("utility_model", "gemma4:e4b"),
    ]
    assert second["models"][0]["context_tokens"] == 32_768

    missing = await check("qwen4:4b")
    assert missing["ok"] is False
    assert missing["message"] == (
        f"Second server ({gpu}): Not on this server: qwen4:4b. Pull it with `ollama pull`."
    )
    assert (await check_model_server(
        LLMSettings(), transport=httpx.MockTransport(either)
    ))["second_server"] is None

async def test_the_openrouter_key_never_reaches_another_server(monkeypatch):
    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-openrouter")
    monkeypatch.setenv("LLM_SERVER_API_KEY", "vm-key")
    seen = []
    await check_model_server(
        LLMSettings(base_url=OLLAMA, **MODELS), transport=server(seen=seen)
    )
    assert {auth for _, auth in seen} == {"Bearer vm-key", None}


async def test_openrouter_checks_the_key_and_reports_listed_context(monkeypatch):
    settings = LLMSettings()  # OpenRouter defaults
    names = (settings.agent_model, settings.extraction_model, settings.merge_model)

    missing = await check_model_server(settings, transport=server(models=names, ollama=False))
    assert missing["ok"] is False and missing["server"] == "openrouter"
    assert missing["message"] == "OpenRouter needs a key; set OPENROUTER_API_KEY"
    assert missing["models"][0]["context_tokens"] == 131_072

    monkeypatch.setenv("OPENROUTER_API_KEY", "sk-bad")
    refused = await check_model_server(
        settings, transport=server(models=names, ollama=False, key_status=401)
    )
    assert refused["key"]["refused"] is True and refused["ok"] is False

    good = await check_model_server(settings, transport=server(models=names, ollama=False))
    assert good["ok"] is True and good["key"]["refused"] is False


async def test_an_address_that_is_not_http_is_rejected_before_any_request():
    def unexpected(request):
        raise AssertionError("no request should be made")

    result = await check_model_server(
        LLMSettings(base_url="localhost:11434", **MODELS), transport=httpx.MockTransport(unexpected)
    )
    assert result["message"] == "The model server address must be an http:// or https:// URL"


async def test_a_server_without_a_model_list_is_reported():
    def respond(request):
        return httpx.Response(200, text="<html>hi</html>")

    result = await check_model_server(
        LLMSettings(base_url=OLLAMA, **MODELS), transport=httpx.MockTransport(respond)
    )
    assert result["reachable"] is True and result["ok"] is False
    assert "did not return an OpenAI-style model list" in result["message"]
    json.dumps(result)  # the API returns it as JSON


async def test_a_key_over_plain_http_outside_the_network_is_warned_about(monkeypatch):
    async def warnings(base_url, **settings):
        return (await check_model_server(
            LLMSettings(base_url=base_url, **MODELS, **settings), transport=server(ollama=False)
        ))["warnings"]

    # No key, nothing to read on the way.
    assert await warnings("http://gpu.example.com/v1") == []
    monkeypatch.setenv("LLM_SERVER_API_KEY", "vm-key")
    assert await warnings("http://gpu.example.com/v1") == [
        "LLM_SERVER_API_KEY would be sent unencrypted to gpu.example.com; "
        "use an https:// address for a server outside your network"
    ]
    assert await warnings("https://gpu.example.com/v1") == []
    for home in (
        "http://localhost:8000/v1", "http://192.168.1.20:8000/v1", "http://10.0.0.5:8000/v1",
        "http://100.101.102.103:8000/v1", "http://[fd00::5]:8000/v1", "http://ollama:11434/v1",
        "http://gpu-box.local:8000/v1", "http://gpu.tail1234.ts.net:8000/v1",
    ):
        assert await warnings(home) == [], home

    # The second server is warned about with its own key.
    monkeypatch.setenv("SECOND_SERVER_API_KEY", "second-key")
    assert await warnings(
        "http://10.0.0.5:8000/v1", utility_model="gemma4:e4b", utility_server="second",
        second_server_url="http://34.120.5.9:8000/v1",
    ) == [
        "SECOND_SERVER_API_KEY would be sent unencrypted to 34.120.5.9; "
        "use an https:// address for a server outside your network"
    ]
