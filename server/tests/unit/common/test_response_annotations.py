"""A message keeps its words when an answer it quoted is forgotten."""

from common.response_annotations import (
    FORGOTTEN_EXCERPT,
    redact_forgotten,
    with_annotations,
)
from runtime.session_runtime import SessionRuntime

QUOTE = {"message_id": 2, "start": 0, "end": 5, "quote": "lupus"}


def test_an_excerpt_of_a_forgotten_message_is_shown_as_forgotten():
    assert with_annotations("Is this right?", [QUOTE]).endswith("selected text: lupus")
    rendered = with_annotations("Is this right?", [QUOTE], forgotten={2})
    assert rendered.startswith("Is this right?")
    assert "lupus" not in rendered and rendered.endswith(FORGOTTEN_EXCERPT)
    assert redact_forgotten([QUOTE], {2}) == [{**QUOTE, "quote": FORGOTTEN_EXCERPT}]
    assert redact_forgotten([QUOTE], set()) == [QUOTE]


def test_history_adds_excerpts_when_read():
    steer = {"steer_id": "s1", "instruction": "Check it", "state": "applied",
             "response_annotations": [QUOTE]}
    turns = SessionRuntime._conversation_turns([
        {"message_id": 3, "role": "user", "content": "Is this right?", "timestamp": 1000,
         "metadata": {"response_annotations": [QUOTE], "run_steer": steer},
         "forgotten_quote_ids": [2]},
        {"message_id": 4, "role": "user", "content": "And this?", "timestamp": 2000,
         "metadata": {"response_annotations": [QUOTE]}, "forgotten_quote_ids": []},
    ])

    forgotten, kept = turns[0]["content"], turns[1]["content"]
    assert forgotten.startswith("Is this right?") and "lupus" not in forgotten
    assert forgotten.count(FORGOTTEN_EXCERPT) == 2  # its own excerpt and its steer's
    assert kept.startswith("And this?") and kept.endswith("selected text: lupus")
