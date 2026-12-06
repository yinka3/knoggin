from types import SimpleNamespace

import pytest

from common.exceptions import ToolExecutionError
from common.schema.source.references import SourceConsulted
from core.agent.tools.sources import AnswerSourceTools


class Harness(AnswerSourceTools):
    def __init__(self, history, sources_by_message, present=None):
        self.user_name, self.project_id, self.session_id = "ada", "project-1", "session-1"
        self.agent_run = SimpleNamespace(history=history)
        self.calls = []
        self.checked = []

        async def get_message_source_refs(message_id, **scope):
            self.calls.append((message_id, scope))
            return sources_by_message.get(message_id, [])

        async def get_document_info(*, document_id):
            return {"relative_path": "notes/plan.md"}

        async def excerpt_still_present(*, document_id, excerpt):
            self.checked.append((document_id, excerpt))
            return (present or {}).get(document_id)

        self.knowledge_store = SimpleNamespace(get_message_source_refs=get_message_source_refs)
        self.document_service = SimpleNamespace(
            get_document_info=get_document_info,
            excerpt_still_present=excerpt_still_present,
        )


def _source(source_status="available", **fields):
    return SourceConsulted(
        locator={"kind": "text_lines", "start_line": 1, "end_line": 2},
        excerpt="the cited passage", source_status=source_status,
        contributing_message_id=12, **fields,
    )


@pytest.mark.no_network
async def test_the_agent_can_list_the_sources_of_an_earlier_answer():
    history = [
        {"message_id": 11, "role": "user", "content": "What is the plan?"},
        {"message_id": 12, "role": "assistant", "content": "The plan is local-only."},
        {"message_id": 13, "role": "user", "content": "And the price?"},
        {"message_id": 14, "role": "assistant", "content": "About $20."},
    ]
    tools = Harness(history, {
        12: [_source(source_kind="text_document", document_id="doc-1", source_project_id="project-1")],
        14: [_source(source_kind="web_page", canonical_url="https://example.com/pricing")],
    })

    latest = await tools.list_answer_sources()
    earlier = await tools.list_answer_sources(answers_back=2)

    assert latest["answer"] == "About $20."
    assert latest["sources"][0]["url"] == "https://example.com/pricing"
    assert earlier["sources"][0]["document"] == "notes/plan.md"
    assert tools.calls[0] == (14, {"user_name": "ada", "project_id": "project-1", "session_id": "session-1"})
    with pytest.raises(ToolExecutionError):
        await tools.list_answer_sources(answers_back=3)


@pytest.mark.no_network
async def test_locations_are_labelled_hints_and_changed_documents_are_rechecked():
    history = [{"message_id": 12, "role": "assistant", "content": "The plan is local-only."}]
    tools = Harness(
        history,
        {12: [
            _source(source_kind="text_document", document_id="same", source_project_id="p"),
            _source("historical", source_kind="text_document", document_id="moved",
                    source_project_id="p"),
            _source("historical", source_kind="text_document", document_id="gone",
                    source_project_id="p"),
            _source("historical", source_kind="text_document", document_id="unknown",
                    source_project_id="p"),
        ]},
        present={"moved": True, "gone": False},
    )

    result = await tools.list_answer_sources()

    assert "not checked against the source" in result["about_sources"]
    sources = result["sources"]
    assert sources[0]["location_hint"] == {"kind": "text_lines", "start_line": 1, "end_line": 2}
    assert "passage_still_present" not in sources[0]
    assert sources[1]["passage_still_present"] is True
    assert sources[2]["passage_still_present"] is False
    assert "passage_still_present" not in sources[3]
    # Only changed documents are re-read, with the full excerpt.
    assert [document for document, _ in tools.checked] == ["moved", "gone", "unknown"]
    assert tools.checked[0][1] == "the cited passage"


@pytest.mark.no_network
async def test_without_a_document_service_changed_sources_are_not_rechecked():
    history = [{"message_id": 12, "role": "assistant", "content": "Answer."}]
    tools = Harness(history, {12: [
        _source("historical", source_kind="text_document", document_id="doc",
                source_project_id="p"),
    ]})
    tools.document_service = None

    result = await tools.list_answer_sources()

    assert result["sources"][0]["document"] == "document doc"
    assert "passage_still_present" not in result["sources"][0]


@pytest.mark.no_network
async def test_sources_the_answer_relied_on_are_marked():
    history = [{"message_id": 12, "role": "assistant", "content": "Answer."}]
    cited = _source(source_kind="web_page", canonical_url="https://example.com/a")
    tools = Harness(history, {12: [
        cited.model_copy(update={"cited": True}),
        _source(source_kind="web_page", canonical_url="https://example.com/b"),
    ]})

    result = await tools.list_answer_sources()

    assert [source.get("used_in_answer") for source in result["sources"]] == [True, None]
    assert "used_in_answer" in result["about_sources"]
