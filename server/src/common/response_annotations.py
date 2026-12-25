"""How selected excerpts of earlier answers are shown to the agent.

A message stores only what the user typed; the excerpts it refers to live in
its metadata and are added when it is read. An excerpt of a message the user
has since forgotten is shown as forgotten, so the rest of the message stays.
"""

from collections.abc import Collection

FORGOTTEN_EXCERPT = "[Forgotten at the user’s request.]"


ANNOTATIONS_HEADING = "\n\n**Response excerpts I am referring to:**\n"


def with_annotations(
    text: str,
    annotations: list[dict] | None,
    forgotten: Collection[int] = (),
) -> str:
    """The user's text followed by the response excerpts it refers to."""

    if not annotations:
        return text
    quoted = "\n".join(
        f"Assistant message {item['message_id']}, selected text: "
        f"{FORGOTTEN_EXCERPT if item['message_id'] in forgotten else item['quote']}"
        for item in annotations
    )
    return f"{text}{ANNOTATIONS_HEADING}{quoted}"


def without_annotations(text: str) -> str:
    """The user's text alone, without the response excerpts added to it."""

    return text.split(ANNOTATIONS_HEADING, 1)[0]


def redact_forgotten(annotations: object, forgotten: Collection[int]) -> object:
    """The same annotations, with each excerpt of a forgotten message replaced."""

    if not isinstance(annotations, list) or not forgotten:
        return annotations
    return [
        {**item, "quote": FORGOTTEN_EXCERPT}
        if isinstance(item, dict) and item.get("message_id") in forgotten else item
        for item in annotations
    ]
