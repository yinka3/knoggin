import httpx
import pytest

from core.agent.tools import search as search_module
from core.agent.tools.search import WebTools, _clamp_limit


class _Web(WebTools):
    def __init__(self):
        self.search_cfg = {}
        self.ddg_calls = []
        self.payloads = []

    async def _search_duckduckgo(self, query, limit, freshness=None):
        self.ddg_calls.append((query, limit, freshness))
        return []

    def _get_http_client(self):
        web = self

        class Client:
            async def post(self, url, json, timeout):
                web.payloads.append(json)
                raise httpx.TimeoutException("slow")

        return Client()


@pytest.mark.no_network
async def test_tavily_sends_the_window_and_fallback_keeps_it():
    web = _Web()

    await web._search_tavily("q", 3, "key", "pd")

    assert web.payloads[0]["time_range"] == "day"
    assert web.ddg_calls == [("q", 3, "pd")]


@pytest.mark.no_network
def test_limits_are_clamped_to_at_least_one():
    assert _clamp_limit(0, 10) == 1
    assert _clamp_limit(-4, 10) == 1
    assert _clamp_limit(50, 10) == 10
    assert _clamp_limit("x", 10) == 5


@pytest.mark.no_network
async def test_search_news_rejects_an_unknown_freshness(monkeypatch):
    monkeypatch.setattr(search_module, "brave_api_key", lambda: "key")
    web = _Web()

    with pytest.raises(search_module.ToolExecutionError):
        await web.search_news("q", freshness="yesterday")
