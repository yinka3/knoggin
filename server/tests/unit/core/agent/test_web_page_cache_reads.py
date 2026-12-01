"""read_web_page with the project's persisted web cache."""

from collections import OrderedDict
from datetime import datetime, timezone

import httpx
import pytest

from core.agent.tools.search import SearchTools

_URL = "https://example.test/research"
_FETCHED_AT = datetime(2026, 11, 28, 9, 30, tzinfo=timezone.utc)
_HTML = (
    b"<html><head><title>Research note</title></head><body><main>"
    b"<h1>Finding</h1><p>First fact.</p><p>Second fact.</p></main></body></html>"
)


class FakeCache:
    def __init__(self, row=None, *, fail=False):
        self.row = row
        self.fail = fail
        self.gets = []
        self.puts = []

    async def get(self, url, *, ttl_days):
        self.gets.append((url, ttl_days))
        if self.fail:
            raise RuntimeError("database down")
        return self.row

    async def put(self, **page):
        self.puts.append(page)
        if self.fail:
            raise RuntimeError("database down")
        return True

    async def is_known(self, url, *, ttl_days):
        return self.row is not None and url == self.row["final_url"]


def _tool(monkeypatch, cache, *, ttl_days=7, known=True):
    fetches = []

    def handler(request):
        fetches.append(str(request.url))
        return httpx.Response(
            200, headers={"content-type": "text/html"}, content=_HTML, request=request
        )

    tool = SearchTools()
    tool._web_page_client = httpx.AsyncClient(
        transport=httpx.MockTransport(handler), follow_redirects=False
    )
    tool._web_page_snapshots = OrderedDict()
    tool._web_page_snapshot_aliases = {}
    monkeypatch.setattr(tool, "_web_page_cache", lambda: cache)
    monkeypatch.setattr(SearchTools, "_web_cache_ttl_days", staticmethod(lambda: ttl_days))
    if known:
        async def is_known(url):
            return True

        monkeypatch.setattr(tool, "web_url_is_known", is_known)
    return tool, fetches


def _cached_page(**overrides):
    row = {
        "kind": "page",
        "final_url": _URL,
        "title": "Cached note",
        "page_text": "# Cached\nKept fact.",
        "pdf_pages": None,
        "html_canonical_url": None,
        "content_hash": "c" * 64,
        "fetched_at": _FETCHED_AT,
    }
    row.update(overrides)
    return row


@pytest.mark.no_network
async def test_a_live_read_is_kept_for_later_runs(monkeypatch):
    cache = FakeCache()
    tool, fetches = _tool(monkeypatch, cache)

    [page] = await tool.read_web_page(_URL)

    assert fetches == [_URL]
    assert "fetched_at" not in page and "note" not in page
    [put] = cache.puts
    assert put["final_url"] == _URL and put["requested_urls"] == [_URL]
    assert put["content_hash"] == page["content_hash"]
    assert put["page_text"].startswith("# Finding") and put["pdf_pages"] is None
    assert put["ttl_days"] == 7


@pytest.mark.no_network
async def test_a_cached_copy_is_read_without_fetching_and_says_when_it_was_fetched(monkeypatch):
    cache = FakeCache(_cached_page())
    tool, fetches = _tool(monkeypatch, cache)

    [page] = await tool.read_web_page(_URL)

    assert fetches == [] and cache.puts == []
    assert page["content"] == "# Cached\nKept fact."
    assert page["fetched_at"] == "2026-11-28T09:30+00:00"
    assert "refresh=true" in page["note"]
    # The source names the cached version, which is the text the agent saw.
    assert page["source_context"]["content_hash"] == "c" * 64


@pytest.mark.no_network
async def test_a_cached_pdf_is_read_page_by_page(monkeypatch):
    cache = FakeCache(_cached_page(
        kind="pdf", page_text=None, pdf_pages=["First page.", None, "Third page."],
    ))
    tool, fetches = _tool(monkeypatch, cache)

    [page] = await tool.read_web_page(_URL, page_number=3)

    assert fetches == []
    assert page["content"] == "Third page."
    assert page["source_context"]["source_kind"] == "web_pdf"
    assert page["fetched_at"] == "2026-11-28T09:30+00:00"


@pytest.mark.no_network
async def test_refresh_fetches_the_live_page_even_with_copies(monkeypatch):
    cache = FakeCache(_cached_page())
    tool, fetches = _tool(monkeypatch, cache)
    await tool.read_web_page(_URL)  # the cached copy, now also in memory

    [page] = await tool.read_web_page(_URL, refresh=True)

    assert fetches == [_URL]
    assert page["content"].startswith("# Finding")
    assert "fetched_at" not in page
    assert len(cache.puts) == 1
    with pytest.raises(Exception, match="refresh must be true or false"):
        await tool.read_web_page(_URL, refresh="yes")


@pytest.mark.no_network
async def test_with_the_cache_off_pages_stay_in_the_run(monkeypatch):
    cache = FakeCache(_cached_page())
    tool, fetches = _tool(monkeypatch, cache, ttl_days=0)

    await tool.read_web_page(_URL)

    assert fetches == [_URL]
    assert cache.gets == [] and cache.puts == []


@pytest.mark.no_network
async def test_a_failing_cache_never_fails_the_read(monkeypatch):
    cache = FakeCache(fail=True)
    tool, fetches = _tool(monkeypatch, cache)

    [page] = await tool.read_web_page(_URL)

    assert fetches == [_URL]
    assert page["content"].startswith("# Finding")
    assert len(cache.gets) == 1 and len(cache.puts) == 1


@pytest.mark.no_network
async def test_a_cached_url_counts_as_known(monkeypatch):
    tool, _ = _tool(monkeypatch, FakeCache(_cached_page()), known=False)

    assert await tool.web_url_is_known(_URL) is True
    assert await tool.web_url_is_known("https://example.test/other") is False
    assert await tool.web_url_is_known("not a url") is False


@pytest.mark.no_network
async def test_without_a_cache_unknown_urls_stay_unknown(monkeypatch):
    tool, _ = _tool(monkeypatch, None, known=False)

    assert await tool.web_url_is_known(_URL) is False
