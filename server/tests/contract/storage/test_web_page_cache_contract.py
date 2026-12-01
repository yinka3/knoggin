import pytest

from core.knowledge.web_page_cache import (
    MIN_CACHED_CHARACTERS,
    WebPageCache,
    purge_web_page_cache,
)

_TEXT = "Kept page text. " * 20
_URL = "https://example.test/page"


async def _seed(client):
    await client.execute(
        "INSERT INTO public.projects (project_id, user_name, name, domain_config) VALUES "
        "('p1', 'ada', 'P1', '{}'::jsonb), ('p2', 'ada', 'P2', '{}'::jsonb), "
        "('p3', 'bob', 'P3', '{}'::jsonb)"
    )


def _cache(client, project_id="p1", user_name="ada"):
    return WebPageCache(client, user_name=user_name, project_id=project_id)


async def _put(cache, *, url=_URL, requested=(), content_hash="a" * 64, text=_TEXT, **extra):
    return await cache.put(
        final_url=url, requested_urls=list(requested) or [url],
        content_hash=content_hash, title="Page", page_text=text, ttl_days=7, **extra,
    )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_page_is_found_by_its_final_or_requested_url_within_one_project(
    real_postgres_client,
):
    await _seed(real_postgres_client)
    cache = _cache(real_postgres_client)

    assert await _put(cache, requested=["https://example.test/old"]) is True

    for url in (_URL, "https://example.test/old"):
        page = await cache.get(url, ttl_days=7)
        assert page["page_text"] == _TEXT and page["kind"] == "page"
        assert await cache.is_known(url, ttl_days=7)
    assert await cache.get("https://example.test/other", ttl_days=7) is None
    # Per project and per user: nobody else sees it.
    assert await _cache(real_postgres_client, "p2").get(_URL, ttl_days=7) is None
    assert await _cache(real_postgres_client, "p3", "bob").get(_URL, ttl_days=7) is None
    assert await _cache(real_postgres_client, "p1", "bob").get(_URL, ttl_days=7) is None
    # A cache turned off finds nothing and keeps nothing.
    assert await cache.get(_URL, ttl_days=0) is None
    assert await cache.is_known(_URL, ttl_days=0) is False


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_short_pages_and_other_users_projects_are_not_kept(real_postgres_client):
    await _seed(real_postgres_client)

    assert await _put(_cache(real_postgres_client), text="x" * (MIN_CACHED_CHARACTERS - 1)) is False
    assert await _put(_cache(real_postgres_client, "p3")) is True  # 'p3' is bob's project
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.web_page_cache"
    ) == {"count": 0}
    assert await _cache(real_postgres_client).put(
        final_url=_URL, requested_urls=[_URL], content_hash="a" * 64, title=None,
        ttl_days=0, page_text=_TEXT,
    ) is False


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_versions_are_kept_apart_and_a_reread_merges_its_urls(real_postgres_client):
    await _seed(real_postgres_client)
    cache = _cache(real_postgres_client)

    await _put(cache, content_hash="a" * 64, text=_TEXT + "old")
    await _put(cache, content_hash="b" * 64, text=_TEXT + "new")
    await _put(cache, content_hash="b" * 64, text=_TEXT + "new",
               requested=["https://example.test/alias"])

    rows = await real_postgres_client.fetch_all(
        "SELECT content_hash, requested_urls FROM public.web_page_cache ORDER BY content_hash"
    )
    assert [row["content_hash"][0] for row in rows] == ["a", "b"]
    assert sorted(rows[1]["requested_urls"]) == ["https://example.test/alias", _URL]
    assert (await cache.get(_URL, ttl_days=7))["content_hash"] == "b" * 64
    assert (await cache.get("https://example.test/alias", ttl_days=7))["page_text"].endswith("new")


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_a_pdf_keeps_its_pages(real_postgres_client):
    await _seed(real_postgres_client)
    cache = _cache(real_postgres_client)

    await cache.put(
        final_url=_URL, requested_urls=[_URL], content_hash="a" * 64, title=None,
        pdf_pages=[_TEXT, None], ttl_days=7,
    )

    page = await cache.get(_URL, ttl_days=7)
    assert page["kind"] == "pdf" and page["pdf_pages"] == [_TEXT, None]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_expired_pages_and_shorter_ttls_hide_copies(real_postgres_client):
    await _seed(real_postgres_client)
    cache = _cache(real_postgres_client)
    await _put(cache)
    await real_postgres_client.execute(
        "UPDATE public.web_page_cache SET fetched_at = now() - interval '3 days', "
        "expires_at = now() + interval '4 days'"
    )

    assert await cache.get(_URL, ttl_days=7) is not None
    # The user lowered the TTL to 2 days: a 3-day-old copy is too old now.
    assert await cache.get(_URL, ttl_days=2) is None

    await real_postgres_client.execute(
        "UPDATE public.web_page_cache SET expires_at = now() - interval '1 minute', "
        "fetched_at = now() - interval '8 days'"
    )
    assert await cache.get(_URL, ttl_days=7) is None


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_purge_drops_expired_pages_then_the_oldest_past_the_cap(real_postgres_client):
    await _seed(real_postgres_client)
    for project_id, url, age_days in (
        ("p1", "https://example.test/oldest", 3),
        ("p2", "https://example.test/middle", 2),
        ("p1", "https://example.test/newest", 1),
        ("p1", "https://example.test/expired", 9),
    ):
        await _put(_cache(real_postgres_client, project_id), url=url)
        await real_postgres_client.execute(
            "UPDATE public.web_page_cache SET fetched_at = now() - make_interval(days => %s), "
            "expires_at = now() + make_interval(days => 7 - %s) WHERE final_url = %s",
            (age_days, age_days, url),
        )
    await _put(_cache(real_postgres_client, "p3", "bob"), url="https://example.test/bobs")
    page_bytes = len(_TEXT.encode())

    deleted = await purge_web_page_cache(
        real_postgres_client, user_name="ada", max_total_bytes=2 * page_bytes
    )

    assert deleted == 2
    rows = await real_postgres_client.fetch_all(
        "SELECT final_url FROM public.web_page_cache ORDER BY final_url"
    )
    # Another user's pages are not counted or touched.
    assert [row["final_url"] for row in rows] == [
        "https://example.test/bobs",
        "https://example.test/middle",
        "https://example.test/newest",
    ]
    with pytest.raises(ValueError):
        await purge_web_page_cache(real_postgres_client, user_name="ada", max_total_bytes=-1)


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_clearing_and_deleting_a_project_remove_only_its_pages(real_postgres_client):
    await _seed(real_postgres_client)
    await _put(_cache(real_postgres_client, "p1"))
    await _put(_cache(real_postgres_client, "p2"))

    assert await _cache(real_postgres_client, "p1", "bob").clear() == 0
    assert await _cache(real_postgres_client, "p1").clear() == 1
    await real_postgres_client.execute("DELETE FROM public.projects WHERE project_id = 'p2'")

    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.web_page_cache"
    ) == {"count": 0}
