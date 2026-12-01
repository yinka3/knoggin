import pytest

from core.knowledge.documents.passages import excerpt_in_texts


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("excerpt", "found"),
    [
        ("def useful():\n    return 42", True),
        # Reflowed whitespace and changed line endings still match.
        ("def useful():  return 42", True),
        ("def useful():\r\n    return 42", True),
        # Excerpts saved from read_project_document carry line numbers.
        ("2: def useful():\n3:     return 42", True),
        ("2: def useful():\n3:\n4: x = 1", False),
        ("def useful():\n    return 43", False),
        ("   ", False),
    ],
)
def test_excerpt_in_texts_matches_the_passage_not_its_layout(excerpt, found):
    text = "one\ndef useful():\n    return 42\n"

    assert excerpt_in_texts(excerpt, [text]) is found


@pytest.mark.unit
@pytest.mark.no_network
def test_line_numbers_are_stripped_only_when_every_line_has_one():
    text = "2: keep this prefix\nother"

    assert excerpt_in_texts("2: keep this prefix", [text]) is True
    assert excerpt_in_texts("2: keep this prefix\nno number here", [text]) is False


@pytest.mark.unit
@pytest.mark.no_network
def test_excerpt_in_texts_searches_every_text():
    assert excerpt_in_texts("page two", ["page one", "page two text"]) is True
    assert excerpt_in_texts("page three", ["page one", "page two"]) is False
