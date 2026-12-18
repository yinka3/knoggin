import hashlib
from types import SimpleNamespace

import pytest

from common.schema.source.references import SourceReferenceCandidate
from core.agent.executor import _ToolCall
from core.agent.sources.document_selection import build_document_selection_candidate
from core.agent.sources.pasted_text import build_pasted_text_candidates
from core.agent.sources.tool_results import capture_tool_source_candidates
from core.agent.tools.search import SearchTools


@pytest.mark.no_network
def test_structured_pasted_text_span_uses_canonical_message_content_and_id():
    message = "Please use this: exact pasted passage. Thanks."
    excerpt = "exact pasted passage"
    start = message.index(excerpt)
    candidates = build_pasted_text_candidates(
        project_id="project-1",
        session_id="session-1",
        source_message_id=42,
        message_content=message,
        agent_run_id="run-1",
        spans=[{"start_char": start, "end_char": start + len(excerpt)}],
    )

    assert len(candidates) == 1
    candidate = candidates[0]
    assert candidate.source_message_id == 42
    assert candidate.locator.model_dump() == {
        "kind": "character_span",
        "start_char": start,
        "end_char": start + len(excerpt),
    }
    assert candidate.excerpt == excerpt
    assert candidate.content_hash == hashlib.sha256(excerpt.encode()).hexdigest()


@pytest.mark.no_network
def test_pasted_text_fallback_recognizes_only_delimited_blocks():
    ordinary_message = "The report says revenue increased."
    fenced_message = "Please summarize:\n```text\nrevenue increased\n```"

    assert build_pasted_text_candidates(
        project_id="project-1",
        session_id="session-1",
        source_message_id=42,
        message_content=ordinary_message,
        agent_run_id="run-1",
    ) == []
    candidates = build_pasted_text_candidates(
        project_id="project-1",
        session_id="session-1",
        source_message_id=42,
        message_content=fenced_message,
        agent_run_id="run-1",
    )
    assert [candidate.excerpt for candidate in candidates] == ["revenue increased"]


@pytest.mark.no_network
def test_pasted_text_rejects_invalid_client_spans():
    with pytest.raises(ValueError, match="character spans"):
        build_pasted_text_candidates(
            project_id="project-1",
            session_id="session-1",
            source_message_id=42,
            message_content="short message",
            agent_run_id="run-1",
            spans=[{"start_char": 0, "end_char": 999}],
        )


@pytest.mark.no_network
def test_document_selection_becomes_a_non_tool_source_candidate():
    candidate = build_document_selection_candidate(
        project_id="project-1",
        session_id="session-1",
        agent_run_id="run-selection",
        selection_context={
            "document_id": "document-1",
            "project_id": "project-2",
            "document_name": "notes.py",
            "relative_path": "docs/notes.py",
            "extension": ".py",
            "content_hash": "a" * 64,
            "parse_snapshot_id": "snapshot-1",
            "locator": {
                "kind": "code_lines",
                "start_line": 4,
                "end_line": 6,
            },
            "excerpt": "4: def answer():\n5:     return 42",
        },
    )

    assert candidate.encounter_kind == "document_selection"
    assert candidate.tool_call_id is None
    assert candidate.source_project_id == "project-2"
    assert candidate.metadata["selection"] is True


@pytest.mark.no_network
def test_web_result_source_context_is_a_discovery_snippet_candidate():
    results = SearchTools._with_search_source_contexts(
        [
            {
                "title": "Quarterly results",
                "url": "https://Example.test/news?q=q2#fragment",
                "snippet": "Revenue rose 18 percent.",
                "_source_provider": "brave",
            }
        ],
        source_kind="web_search_result",
        query="quarterly revenue",
        fallback_provider="duckduckgo",
    )

    source_context = results[0]["source_context"]
    assert "_source_provider" not in results[0]
    assert results[0]["source_kind"] == "web_search_result"
    assert results[0]["provider"] == "brave"
    assert results[0]["query"] == "quarterly revenue"
    assert results[0]["rank"] == 1
    assert source_context["canonical_url"] == "https://example.test/news?q=q2"
    assert source_context["excerpt"] == "Revenue rose 18 percent."
    assert source_context["locator"] == {
        "kind": "search_result",
        "provider": "brave",
        "query": "quarterly revenue",
        "rank": 1,
    }
    assert source_context["metadata"]["discovery_snippet"] is True
    candidate = SourceReferenceCandidate.model_validate(
        {
            **source_context,
            "project_id": "project-1",
            "session_id": "session-1",
            "encounter_kind": "web_search",
            "agent_run_id": "run-1",
            "tool_call_id": "call-1",
            "result_position": 0,
        }
    )
    assert candidate.source_kind == "web_search_result"


@pytest.mark.no_network
@pytest.mark.parametrize(
    "result",
    [
        {"title": "No Results", "url": "", "snippet": "Nothing found."},
        {"title": "Search Error", "url": "", "snippet": "Timed out."},
        {"title": "Useful", "url": "", "snippet": "No URL was returned."},
        {"title": "Useful", "url": "https://example.test", "snippet": "   "},
    ],
)
def test_search_adapter_excludes_notices_errors_and_incomplete_results(result):
    results = SearchTools._with_search_source_contexts(
        [result],
        source_kind="news_search_result",
        query="latest updates",
        fallback_provider="brave",
    )

    assert "source_context" not in results[0]


@pytest.mark.no_network
def test_read_web_page_source_context_is_captured_as_read_evidence():
    ctx = SimpleNamespace(
        project_id="project-1",
        session_id="session-1",
        run_id="run-web-read",
    )
    content_hash = "d" * 64
    result = {
        "data": [
            {
                "title": "Report",
                "url": "https://example.test/report",
                "content": "Observed page text.",
                "source_context": {
                    "source_kind": "web_page",
                    "canonical_url": "https://example.test/report",
                    "content_hash": content_hash,
                    "locator": {"kind": "text_lines", "start_line": 1, "end_line": 1},
                    "excerpt": "Observed page text.",
                    "metadata": {"title": "Report"},
                },
            }
        ]
    }

    candidates = capture_tool_source_candidates(
        ctx,
        _ToolCall(name="read_web_page", call_id="call-web-read"),
        result,
    )

    assert len(candidates) == 1
    assert candidates[0].source_kind == "web_page"
    assert candidates[0].encounter_kind == "web_read"
    assert candidates[0].locator.model_dump(exclude_none=True) == {
        "kind": "text_lines",
        "start_line": 1,
        "end_line": 1,
    }


@pytest.mark.no_network
def test_read_external_pdf_source_context_is_captured_with_page_locator():
    ctx = SimpleNamespace(
        project_id="project-1",
        session_id="session-1",
        run_id="run-web-pdf-read",
    )
    result = {
        "data": [
            {
                "source_context": {
                    "source_kind": "web_pdf",
                    "canonical_url": "https://example.test/report.pdf",
                    "content_hash": "e" * 64,
                    "locator": {"kind": "pdf_page", "page": 2},
                    "excerpt": "Observed PDF page text.",
                    "metadata": {"title": "Report"},
                }
            }
        ]
    }

    candidates = capture_tool_source_candidates(
        ctx,
        _ToolCall(name="read_web_page", call_id="call-web-pdf-read"),
        result,
    )

    assert len(candidates) == 1
    assert candidates[0].source_kind == "web_pdf"
    assert candidates[0].encounter_kind == "web_read"
    assert candidates[0].locator.model_dump(exclude_none=True) == {
        "kind": "pdf_page",
        "page": 2,
    }


def _file_context(**overrides):
    context = {
        "source_kind": "text_document",
        "document_id": "00000000-0000-0000-0000-000000000301",
        "source_project_id": "project-1",
        "content_hash": "f" * 64,
        "locator": {"kind": "text_lines", "start_line": 3, "end_line": 4},
        "excerpt": "def run():",
        "metadata": {"document_name": "run.py", "relative_path": "app/run.py"},
    }
    context.update(overrides)
    return context


_CTX = SimpleNamespace(project_id="project-1", session_id="session-1", run_id="run-files")


@pytest.mark.no_network
def test_a_file_read_is_captured_from_a_single_result_object():
    result = {"data": {"content": "def run():", "source_context": _file_context()}}

    [candidate] = capture_tool_source_candidates(
        _CTX, _ToolCall(name="read_project_file", call_id="call-read"), result
    )

    assert candidate.source_kind == "text_document"
    assert candidate.encounter_kind == "file_read"
    assert candidate.parse_snapshot_id is None
    assert candidate.result_position == 0


@pytest.mark.no_network
def test_grep_matches_are_captured_in_result_order():
    result = {
        "data": {
            "matches": [
                {"path": "build/out.py", "line": 1, "text": "x"},
                {"path": "app/run.py", "line": 3, "text": "def run():",
                 "source_context": _file_context()},
            ],
            "truncated": False,
        }
    }

    [candidate] = capture_tool_source_candidates(
        _CTX, _ToolCall(name="grep_project_files", call_id="call-grep"), result
    )

    assert candidate.encounter_kind == "file_search"
    # The result object is position 0; matches follow it.
    assert candidate.result_position == 2


@pytest.mark.no_network
@pytest.mark.parametrize("tool", ["run_workspace_command", "run_approved_command"])
def test_command_output_is_captured_as_a_command_run(tool):
    result = {
        "data": {
            "exit_code": 1,
            "source_context": {
                "source_kind": "command_output",
                "content_hash": "a" * 64,
                "locator": {"kind": "command_output"},
                "excerpt": "Exit code: 1",
                "metadata": {"command": "pytest", "network": tool == "run_approved_command"},
            },
        }
    }

    [candidate] = capture_tool_source_candidates(
        _CTX, _ToolCall(name=tool, call_id="call-command"), result
    )

    assert candidate.source_kind == "command_output"
    assert candidate.encounter_kind == "command_run"


@pytest.mark.no_network
def test_fenced_block_inside_a_pasted_text_span_is_one_candidate():
    message = "<pasted_text>\n```text\nrevenue increased\n```\n</pasted_text>"

    candidates = build_pasted_text_candidates(
        project_id="project-1",
        session_id="session-1",
        source_message_id=42,
        message_content=message,
        agent_run_id="run-1",
    )

    assert len(candidates) == 1
    assert "revenue increased" in candidates[0].excerpt
