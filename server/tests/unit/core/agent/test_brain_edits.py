import pytest

from core.agent.brain_store import changes_meaning


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("before", "after", "changed"),
    [
        ("Keep answers short please", "keep answers short, please!", False),
        ("Keep  answers\nshort.", "Keep answers short", False),
        ("Keep answers short", "Keep answers shrot", True),  # a typo fix is a new word
        ("Keep answers short", "Don't keep answers short", True),
        ("Keep answers short", "Keep answers not short", True),
        ("It costs 3.5 euros", "It costs 35 euros", True),
        ("Due March 13", "Due March 3", True),
        ("Due on 13/03", "Due on 13/03.", False),
        (None, "Something", True),
    ],
)
def test_only_an_edit_to_the_words_can_change_what_a_message_taught(before, after, changed):
    assert changes_meaning(before, after) is changed
