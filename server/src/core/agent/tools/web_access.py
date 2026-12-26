"""Tell a sign-in, paywall or cookie-consent page from the page that was asked for.

Such a page reads as text like any other, so without a check its teaser or
form is cached and cited as if it were the article. Each signal here is one a
reader would trust: the publisher's own paywall markup, a redirect to a login
or consent page, and, on a short page only, a password field or wall wording.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Iterator, Literal, Optional
from urllib.parse import urlsplit

from bs4 import BeautifulSoup

WallKind = Literal["paywall", "login_wall", "consent_wall"]

# Below this many characters of readable text a page is mostly its wall; a
# full article that happens to have a sign-in form in its header is longer.
SHORT_PAGE_CHARACTERS = 1500

_PATH_WALLS: tuple[tuple[WallKind, re.Pattern[str]], ...] = (
    ("login_wall", re.compile(
        r"(^|/)(log-?in|sign-?in|signon|sso|auth|authenticate|session/new)(/|$|\.)", re.I
    )),
    ("paywall", re.compile(r"(^|/)(subscribe|subscription|paywall|register)(/|$|\.)", re.I)),
    ("consent_wall", re.compile(r"(^|/)(consent|gdpr|cookie-?wall|privacy-?gate)(/|$|\.)", re.I)),
)
_HOST_WALLS: tuple[tuple[WallKind, re.Pattern[str]], ...] = (
    ("consent_wall", re.compile(r"^consent\.", re.I)),
    ("login_wall", re.compile(r"^(login|signin|accounts?|auth|sso|id)\.", re.I)),
)
_WORDING_WALLS: tuple[tuple[WallKind, re.Pattern[str]], ...] = (
    ("paywall", re.compile(
        r"subscribe (now )?to (continue|keep) reading"
        r"|(continue|keep) reading (with|for) (a |an )?(subscription|subscriber)"
        r"|this (article|story|content) is (only )?(available )?(for|to) (subscribers|members)"
        r"|(already a subscriber|become a (subscriber|member))\b.{0,80}\b(sign|log) ?in"
        r"|member-only story"
        r"|you('ve| have) (reached|used) (your|all of your) (free|monthly) (article|story)",
        re.I | re.S,
    )),
    ("login_wall", re.compile(
        r"(sign|log) ?in to (continue|read|view|see|access)"
        r"|you (must|need to) (be )?(signed|logged) ?in"
        r"|create a free account to (continue|read)",
        re.I,
    )),
    ("consent_wall", re.compile(
        r"(accept|agree to) (all )?(the use of )?cookies to (continue|view|access)"
        r"|before you continue to"
        r"|we value your privacy.{0,200}\b(accept|agree)",
        re.I | re.S,
    )),
)
_MESSAGES = {
    "paywall": "the text may be only the start of the article",
    "login_wall": "the text may be a sign-in page, not the page that was asked for",
    "consent_wall": "the text may be a cookie-consent page, not the page that was asked for",
}


@dataclass(frozen=True)
class PageMarkup:
    """What the wall check needs from markup that extraction strips."""

    marked_not_free: bool = False
    has_password_field: bool = False


def page_markup(soup: BeautifulSoup) -> PageMarkup:
    """Read before scripts and forms are removed from ``soup``."""

    return PageMarkup(
        marked_not_free=_marked_not_free(soup),
        has_password_field=soup.find(
            "input", attrs={"type": re.compile("^password$", re.I)}
        ) is not None,
    )


@dataclass(frozen=True)
class AccessWall:
    kind: WallKind
    reason: str

    def note(self) -> str:
        label = {"paywall": "a paywall", "login_wall": "a sign-in page",
                 "consent_wall": "a cookie-consent page"}[self.kind]
        return (
            f"This looks like {label} ({self.reason}): {_MESSAGES[self.kind]}. "
            "Do not treat it as the whole page; say so if it is all there is."
        )


def detect_access_wall(
    markup: Optional[PageMarkup],
    *,
    text: str,
    requested_url: str,
    final_url: str,
) -> Optional[AccessWall]:
    """The wall this page shows instead of its content, or None.

    ``markup`` comes from the page before extraction (None for plain text);
    ``text`` is the readable text the agent would get.
    """

    if markup is not None and markup.marked_not_free:
        return AccessWall("paywall", "the page marks itself isAccessibleForFree: false")

    redirected = _redirect_wall(requested_url, final_url)
    if redirected is not None:
        return redirected

    if len(text) >= SHORT_PAGE_CHARACTERS:
        return None
    if markup is not None and markup.has_password_field:
        return AccessWall("login_wall", "a short page with a password field")
    for kind, pattern in _WORDING_WALLS:
        match = pattern.search(text)
        if match:
            return AccessWall(kind, f'a short page saying "{_quote(match.group(0))}"')
    return None


def _marked_not_free(soup: BeautifulSoup) -> bool:
    for script in soup.find_all("script", attrs={"type": re.compile(r"ld\+json", re.I)}):
        try:
            data = json.loads(script.string or script.get_text() or "")
        except (ValueError, TypeError):
            continue
        for node in _json_nodes(data):
            if str(node.get("isAccessibleForFree", "")).strip().lower() == "false":
                return True
    return False


def _json_nodes(data: Any) -> Iterator[dict]:
    if isinstance(data, dict):
        yield data
        for value in data.values():
            if isinstance(value, (dict, list)):
                yield from _json_nodes(value)
    elif isinstance(data, list):
        for value in data:
            yield from _json_nodes(value)


def _redirect_wall(requested_url: str, final_url: str) -> Optional[AccessWall]:
    requested, final = urlsplit(requested_url), urlsplit(final_url)
    if (requested.hostname, requested.path) == (final.hostname, final.path):
        return None
    final_host = final.hostname or ""
    if final_host != (requested.hostname or ""):
        for kind, pattern in _HOST_WALLS:
            if pattern.search(final_host):
                return AccessWall(kind, f"the request was redirected to {final_host}")
    for kind, pattern in _PATH_WALLS:
        # A page whose own address is /subscribe was asked for as such.
        if pattern.search(final.path) and not pattern.search(requested.path):
            return AccessWall(kind, f"the request was redirected to {final.path}")
    return None


def _quote(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= 80 else text[:77] + "..."
