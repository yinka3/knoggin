"""Find a cited excerpt again in a document's current text."""

import re
from typing import Iterable

# read_project_document returns lines as "12: text"; refs from it store that.
_NUMBERED_LINE = re.compile(r"^\d+: ?")


def _collapse(text: str) -> str:
    return " ".join(text.split())


def _excerpt_variants(excerpt: str) -> set[str]:
    variants = {_collapse(excerpt)}
    lines = excerpt.splitlines()
    if lines and all(_NUMBERED_LINE.match(line) for line in lines if line.strip()):
        variants.add(
            _collapse("\n".join(_NUMBERED_LINE.sub("", line, count=1) for line in lines))
        )
    return {variant for variant in variants if variant}


def excerpt_in_texts(excerpt: str, texts: Iterable[str]) -> bool:
    """Whether the excerpt still appears in any of the texts.

    Whitespace is collapsed on both sides, so reflowed lines and changed line
    endings still match; a changed word does not.
    """

    variants = _excerpt_variants(excerpt)
    if not variants:
        return False
    return any(
        variant in collapsed
        for collapsed in (_collapse(text) for text in texts)
        for variant in variants
    )
