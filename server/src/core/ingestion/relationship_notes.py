"""Write relationship notes again after the user forgets some of their evidence.

A note quotes or paraphrases the messages behind a relationship. When some of
those messages are forgotten, readers hide the note until it is written again
here, from the remaining messages only, so the model never sees what was
forgotten. If the remaining messages no longer show the relationship, it goes.
"""

from __future__ import annotations

from typing import Any

from common.schema.ingestion.extraction import RelationshipNoteRewrites
from common.utils.prompt_loader import load_named_prompt

# Per relationship: the newest remaining messages, each already cut to 2,000
# characters by the reader.
MAX_MESSAGES_PER_NOTE = 8
MAX_NOTE_CHARS = 1000
NOTES_PER_CALL = 10


async def rewrite_notes(
    llm: Any, *, user_name: str, observations: list[dict],
) -> dict[int, tuple[bool, str | None]]:
    """Whether each observation is still supported, and its new note.

    Raises when the model leaves one out, so the caller tries again later
    instead of erasing what it could not account for.
    """

    handles = {f"R{index}": row for index, row in enumerate(observations, 1)}
    blocks = []
    for handle, row in handles.items():
        lines = [f"{handle}: {row['source']} -[{row['label']}]-> {row['target']}"]
        for message in (row["messages"] or [])[-MAX_MESSAGES_PER_NOTE:]:
            role = "USER" if message["role"] == "user" else "ASSISTANT"
            lines.append(f"  {role}: {message['content']}")
        blocks.append("\n".join(lines))
    result = await llm.generate_structured(
        response_model=RelationshipNoteRewrites,
        system=load_named_prompt("rewrite_relationship_notes", user_name=user_name),
        user="RELATIONSHIPS:\n\n" + "\n\n".join(blocks),
        temperature=0.0,
    )
    decided: dict[int, tuple[bool, str | None]] = {}
    for item in result.notes:
        row = handles.get(item.relationship)
        if row is None:
            continue
        note = (item.note or "")[:MAX_NOTE_CHARS].strip() or None
        decided[row["observation_id"]] = (item.supported, note if item.supported else None)
    missing = [row for row in observations if row["observation_id"] not in decided]
    if missing:
        raise RuntimeError(f"The model left out {len(missing)} relationship notes")
    return decided


def without_forgotten_values(note: str | None, values: list[str] | None) -> str | None:
    """No note at all when it repeats a phrase the user asked to forget."""

    if note is None:
        return None
    lowered = note.casefold()
    if any(value and value.casefold() in lowered for value in values or ()):
        return None
    return note
