"""Whether one name is a shorter form of another, by its words.

"Ashby team" is a form of "Ashby county survey team", "P. Raman" of "Priya
Raman" and "Priya" of either Priya; "product team" is not a form of the
first, nor "R. Raman" of the second. Entity resolution uses it to find a
person written with an initial and to turn down a fuzzy match that shares
only a generic word; duplicate detection uses it to pair entities whose
names are forms of one another.
"""

from __future__ import annotations

import re
from typing import List

from rapidfuzz import fuzz

# Words a name can carry that do not tell one entity from another.
NAME_FILLERS = frozenset({
    "the", "a", "an", "our", "my", "your", "their", "his", "her", "its",
    "this", "that", "of", "and",
})
# A word this close to one of the other name's words counts as it (a typo).
_SAME_WORD_RATIO = 85


def name_words(name: str) -> List[str]:
    """A name's words, casefolded, without filler words."""

    return [word for word in re.findall(r"\w+", name.casefold()) if word not in NAME_FILLERS]


def words_cover(mention: str, name: str) -> bool:
    """Whether every word of ``mention`` stands for a word of ``name``.

    A full word must be in the name, or be a near spelling of one of its
    words; a single letter must be the initial of a word no full word took.
    At least one full word is needed.
    """

    words = name_words(mention)
    remaining = name_words(name)
    full = [word for word in words if len(word) > 1]
    if not full:
        return False
    for word in full:
        if word in remaining:
            remaining.remove(word)
            continue
        near = next(
            (
                other for other in remaining
                if len(word) > 3 and len(other) > 3
                and fuzz.ratio(word, other) >= _SAME_WORD_RATIO
            ),
            None,
        )
        if near is None:
            return False
        remaining.remove(near)
    for initial in (word for word in words if len(word) == 1):
        match = next(
            (other for other in remaining if len(other) > 1 and other.startswith(initial)),
            None,
        )
        if match is None:
            return False
        remaining.remove(match)
    return True


__all__ = ["NAME_FILLERS", "name_words", "words_cover"]
