"""Web pages the agent read, kept for a few days per project.

A later run can re-read a page from here instead of fetching it again, so a
web source ref can be checked against the text the agent actually saw. The
text stays untrusted page content, handled exactly like a live read.
"""

from __future__ import annotations

import json
from typing import Any, Dict, Optional, Sequence

from common.scoping import require_scope_value

# A page shorter than this is usually an error, login, or consent page.
MIN_CACHED_CHARACTERS = 200

_SCOPE = """
    FROM public.web_page_cache AS cache
    JOIN public.projects AS project ON project.project_id = cache.project_id
    WHERE cache.project_id = %(project_id)s
      AND project.user_name = %(user_name)s
"""
_LIVE = """
      AND cache.expires_at > now()
      AND cache.fetched_at > now() - make_interval(days => %(ttl_days)s)
"""
_MATCHES_URL = """
      AND (cache.final_url = %(url)s OR %(url)s = ANY(cache.requested_urls))
"""


class WebPageCache:
    """One project's cached web pages."""

    def __init__(self, client, *, user_name: str, project_id: str) -> None:
        self.client = client
        self.user_name = require_scope_value(user_name, "user_name", "WebPageCache")
        self.project_id = require_scope_value(project_id, "project_id", "WebPageCache")

    def _params(self, **extra: Any) -> Dict[str, Any]:
        return {"project_id": self.project_id, "user_name": self.user_name, **extra}

    async def get(self, url: str, *, ttl_days: int) -> Optional[Dict[str, Any]]:
        """The newest live copy of a page reached at this URL, or None."""
        if ttl_days <= 0:
            return None
        row = await self.client.fetch_one(
            "SELECT cache.*" + _SCOPE + _LIVE + _MATCHES_URL
            + " ORDER BY cache.fetched_at DESC LIMIT 1",
            self._params(url=url, ttl_days=ttl_days),
        )
        if row is None:
            return None
        page = dict(row)
        if isinstance(page.get("pdf_pages"), str):
            page["pdf_pages"] = json.loads(page["pdf_pages"])
        return page

    async def is_known(self, url: str, *, ttl_days: int) -> bool:
        """Whether a live copy exists: its URL was allowed when first read."""
        if ttl_days <= 0:
            return False
        row = await self.client.fetch_one(
            "SELECT 1 AS found" + _SCOPE + _LIVE + _MATCHES_URL + " LIMIT 1",
            self._params(url=url, ttl_days=ttl_days),
        )
        return row is not None

    async def put(
        self,
        *,
        final_url: str,
        requested_urls: Sequence[str],
        content_hash: str,
        title: Optional[str],
        page_text: Optional[str] = None,
        pdf_pages: Optional[Sequence[Optional[str]]] = None,
        html_canonical_url: Optional[str] = None,
        ttl_days: int,
    ) -> bool:
        """Keep one read page; False when the cache is off or the page too short.

        Re-reading the same version refreshes its expiry and adds any new URL
        that led to it.
        """
        if ttl_days <= 0 or (page_text is None) == (pdf_pages is None):
            return False
        texts = [page_text] if page_text is not None else [p for p in pdf_pages if p]
        size_bytes = sum(len(text.encode("utf-8")) for text in texts)
        if sum(len(text) for text in texts) < MIN_CACHED_CHARACTERS:
            return False
        await self.client.execute(
            """
            INSERT INTO public.web_page_cache (
                project_id, final_url, content_hash, requested_urls, kind, title,
                html_canonical_url, page_text, pdf_pages, size_bytes, fetched_at,
                expires_at
            )
            SELECT project.project_id, %(final_url)s, %(content_hash)s,
                   %(requested_urls)s, %(kind)s, %(title)s, %(html_canonical_url)s,
                   %(page_text)s, %(pdf_pages)s::jsonb, %(size_bytes)s, now(),
                   now() + make_interval(days => %(ttl_days)s)
            FROM public.projects AS project
            WHERE project.project_id = %(project_id)s
              AND project.user_name = %(user_name)s
            ON CONFLICT (project_id, final_url, content_hash) DO UPDATE
            SET requested_urls = ARRAY(
                    SELECT DISTINCT url FROM unnest(
                        public.web_page_cache.requested_urls || EXCLUDED.requested_urls
                    ) AS url
                ),
                title = EXCLUDED.title,
                fetched_at = EXCLUDED.fetched_at,
                expires_at = EXCLUDED.expires_at
            """,
            self._params(
                final_url=final_url,
                content_hash=content_hash,
                requested_urls=sorted(set(requested_urls) | {final_url}),
                kind="page" if page_text is not None else "pdf",
                title=title,
                html_canonical_url=html_canonical_url,
                page_text=page_text,
                pdf_pages=None if pdf_pages is None else json.dumps(list(pdf_pages)),
                size_bytes=size_bytes,
                ttl_days=ttl_days,
            ),
        )
        return True

    async def clear(self) -> int:
        """Forget every cached page of this project."""
        return await self.client.execute(
            """
            DELETE FROM public.web_page_cache AS cache
            USING public.projects AS project
            WHERE project.project_id = cache.project_id
              AND cache.project_id = %(project_id)s
              AND project.user_name = %(user_name)s
            """,
            self._params(),
        )


async def purge_web_page_cache(client, *, user_name: str, max_total_bytes: int) -> int:
    """Drop expired pages, then the oldest until the user's total fits."""
    user_name = require_scope_value(user_name, "user_name", "purge_web_page_cache")
    if isinstance(max_total_bytes, bool) or not isinstance(max_total_bytes, int) or max_total_bytes < 0:
        raise ValueError("max_total_bytes must be a non-negative integer")
    expired = await client.execute(
        """
        DELETE FROM public.web_page_cache AS cache
        USING public.projects AS project
        WHERE project.project_id = cache.project_id
          AND project.user_name = %(user_name)s
          AND cache.expires_at <= now()
        """,
        {"user_name": user_name},
    )
    over_cap = await client.execute(
        """
        WITH ranked AS (
            SELECT cache.project_id, cache.final_url, cache.content_hash,
                   sum(cache.size_bytes) OVER (
                       ORDER BY cache.fetched_at DESC, cache.project_id,
                                cache.final_url, cache.content_hash
                   ) AS kept_bytes
            FROM public.web_page_cache AS cache
            JOIN public.projects AS project ON project.project_id = cache.project_id
            WHERE project.user_name = %(user_name)s
        )
        DELETE FROM public.web_page_cache AS cache
        USING ranked
        WHERE cache.project_id = ranked.project_id
          AND cache.final_url = ranked.final_url
          AND cache.content_hash = ranked.content_hash
          AND ranked.kept_bytes > %(max_total_bytes)s
        """,
        {"user_name": user_name, "max_total_bytes": max_total_bytes},
    )
    return expired + over_cap
