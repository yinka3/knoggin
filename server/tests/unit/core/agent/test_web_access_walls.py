"""Sign-in, paywall and consent pages are flagged on read and never cached."""

from collections import OrderedDict

import httpx
import pytest

from core.agent.tools.search import SearchTools
from tests.unit.core.agent.test_web_page_cache_reads import FakeCache

_ARTICLE = " ".join(
    f"Paragraph {n} of the report explains how the heat island effect changes "
    "night-time temperatures in dense neighbourhoods."
    for n in range(30)
)


def _page(body: str, head: str = "") -> bytes:
    return (
        f"<html><head><title>Page</title>{head}</head><body>{body}</body></html>"
    ).encode()


def _tool(monkeypatch, routes):
    """``routes`` maps a URL path to (status, headers, body)."""

    def handler(request):
        status, headers, body = routes[request.url.path]
        return httpx.Response(status, headers=headers, content=body, request=request)

    tool = SearchTools()
    tool._web_page_client = httpx.AsyncClient(
        transport=httpx.MockTransport(handler), follow_redirects=False
    )
    tool._web_page_snapshots = OrderedDict()
    tool._web_page_snapshot_aliases = {}
    cache = FakeCache()
    monkeypatch.setattr(tool, "_web_page_cache", lambda: cache)
    monkeypatch.setattr(SearchTools, "_web_cache_ttl_days", staticmethod(lambda: 7))

    async def is_known(url):
        return True

    monkeypatch.setattr(tool, "web_url_is_known", is_known)
    return tool, cache


async def _read(monkeypatch, routes, path="/story"):
    tool, cache = _tool(monkeypatch, routes)
    try:
        result = await tool.read_web_page(f"https://news.example.test{path}")
    finally:
        await tool._web_page_client.aclose()
    return result[0], cache


_HTML = {"content-type": "text/html; charset=utf-8"}
_PAYWALL_LD = (
    '<script type="application/ld+json">{"@context": "https://schema.org", '
    '"@graph": [{"@type": "NewsArticle", "isAccessibleForFree": "False", '
    '"hasPart": {"@type": "WebPageElement", "isAccessibleForFree": false}}]}</script>'
)

WALLS = [
    pytest.param(
        {"/story": (200, _HTML, _page(f"<main><p>{_ARTICLE[:400]}</p></main>", _PAYWALL_LD))},
        "paywall", "isAccessibleForFree", id="paywall-markup",
    ),
    pytest.param(
        {
            "/story": (302, {"location": "/account/login?next=/story"}, b""),
            "/account/login": (200, _HTML, _page(
                "<main><h1>Welcome back</h1><p>Use your email to continue to the news "
                "site and read everything in your account.</p></main>"
            )),
        },
        "login_wall", "redirected to /account/login", id="redirect-to-login",
    ),
    pytest.param(
        {"/story": (200, _HTML, _page(
            "<main><h1>Members area</h1><p>Enter your details below.</p>"
            "<form><input type='email'><input type='PASSWORD'></form></main>"
        ))},
        "login_wall", "password field", id="short-page-with-password",
    ),
    pytest.param(
        {"/story": (200, _HTML, _page(
            "<main><h1>Council approves the new transit plan</h1>"
            "<p>The vote came after a long debate.</p>"
            "<p>Subscribe to continue reading. Already a subscriber? Sign in.</p></main>"
        ))},
        "paywall", "Subscribe to continue reading", id="subscribe-wording",
    ),
    pytest.param(
        {"/story": (200, _HTML, _page(
            "<main><h1>Before you continue to News</h1><p>We use cookies and data to "
            "deliver our services. Accept all to continue.</p></main>"
        ))},
        "consent_wall", "Before you continue to", id="consent-wording",
    ),
]


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize("routes, kind, reason", WALLS)
async def test_a_wall_is_flagged_to_the_agent_and_not_cached(monkeypatch, routes, kind, reason):
    page, cache = await _read(monkeypatch, routes)

    # The text still reaches the agent, with what it probably is.
    assert page["content"]
    assert page["access"] == kind
    assert reason in page["note"]
    assert "Do not treat it as the whole page" in page["note"]
    # A later run fetches the page again instead of reusing the wall.
    assert cache.puts == []


OPEN = [
    pytest.param(
        {"/story": (200, _HTML, _page(
            "<header><form><input type='password'></form></header>"
            f"<main><h1>Report</h1><p>{_ARTICLE}</p></main>"
            "<footer>Subscribe to continue reading our newsletter</footer>"
        ))},
        id="long-article-with-header-login-and-footer-subscribe",
    ),
    pytest.param(
        {"/story": (200, _HTML, _page(
            "<main><h1>Short note</h1><p>The meeting moved to Thursday.</p></main>",
            '<script type="application/ld+json">{"@type": "NewsArticle", '
            '"isAccessibleForFree": true}</script>',
        ))},
        id="short-free-page",
    ),
    pytest.param(
        {
            "/story": (301, {"location": "/2026/12/story"}, b""),
            "/2026/12/story": (200, _HTML, _page(f"<main><p>{_ARTICLE}</p></main>")),
        },
        id="ordinary-redirect",
    ),
]


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize("routes", OPEN)
async def test_an_open_page_is_not_flagged_and_is_cached(monkeypatch, routes):
    page, cache = await _read(monkeypatch, routes)

    assert "access" not in page
    assert "note" not in page
    assert len(cache.puts) == 1


@pytest.mark.unit
@pytest.mark.no_network
async def test_a_page_asked_for_at_its_own_subscribe_address_is_not_a_redirect_wall(
    monkeypatch,
):
    routes = {"/subscribe": (200, _HTML, _page(f"<main><p>{_ARTICLE}</p></main>"))}

    page, cache = await _read(monkeypatch, routes, path="/subscribe")

    assert "access" not in page
    assert len(cache.puts) == 1
