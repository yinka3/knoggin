from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from common.schema.source.locators import (
    CodeLineLocator,
    CsvRowLocator,
    LayoutRegionLocator,
    PastedTextLocator,
    PdfPageLocator,
    SearchResultLocator,
    TextLineLocator,
)
from common.schema.source.references import (
    SourceReference,
    SourceReferenceCandidate,
)

CONTENT_HASH = "a" * 64


def _candidate(**overrides):
    payload = {
        "project_id": "project-1",
        "session_id": "session-1",
        "source_kind": "pdf_document",
        "document_id": "document-1",
        "parse_snapshot_id": "snapshot-1",
        "source_project_id": "project-1",
        "content_hash": CONTENT_HASH,
        "locator": {
            "kind": "layout_region",
            "page": 2,
            "element_type": "page",
            "extraction_method": "native_text",
        },
        "excerpt": "The second page's retrieved passage.",
        "metadata": {"document_name": "two-page-report.pdf"},
        "encounter_kind": "document_search",
        "agent_run_id": "run-1",
        "tool_call_id": "call-1",
        "result_position": 0,
    }
    payload.update(overrides)
    if payload["source_kind"] not in {"pdf_document", "text_document"}:
        payload["source_project_id"] = None
        payload["parse_snapshot_id"] = None
    return payload


@pytest.mark.unit
@pytest.mark.no_network
def test_pdf_candidate_binds_a_layout_aware_snapshot():
    candidate = SourceReferenceCandidate.model_validate(_candidate())

    assert candidate.locator == LayoutRegionLocator(
        page=2,
        element_type="page",
        extraction_method="native_text",
    )
    assert candidate.parse_snapshot_id == "snapshot-1"
    assert candidate.metadata["document_name"] == "two-page-report.pdf"


@pytest.mark.unit
@pytest.mark.no_network
def test_pasted_text_candidate_requires_a_canonical_message_span():
    candidate = SourceReferenceCandidate.model_validate(
        _candidate(
            source_kind="user_pasted_text",
            document_id=None,
            source_message_id=42,
            canonical_url=None,
            locator={"kind": "character_span", "start_char": 14, "end_char": 51},
            excerpt="The explicitly pasted source material.",
            metadata={},
            encounter_kind="user_pasted_text",
            tool_call_id=None,
        )
    )

    assert candidate.locator == PastedTextLocator(start_char=14, end_char=51)
    assert candidate.source_message_id == 42


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("source_kind", "encounter_kind"),
    [
        ("web_search_result", "web_search"),
        ("news_search_result", "news_search"),
    ],
)
def test_search_candidates_are_explicitly_discovery_snippets(
    source_kind, encounter_kind
):
    candidate = SourceReferenceCandidate.model_validate(
        _candidate(
            source_kind=source_kind,
            document_id=None,
            canonical_url="https://example.test/report",
            locator={
                "kind": "search_result",
                "provider": "example-search",
                "query": "quarterly report",
                "rank": 1,
            },
            excerpt="Provider-returned result snippet.",
            metadata={"title": "Quarterly report", "discovery_snippet": True},
            encounter_kind=encounter_kind,
        )
    )

    assert candidate.locator == SearchResultLocator(
        provider="example-search", query="quarterly report", rank=1
    )
    assert candidate.metadata["discovery_snippet"] is True


@pytest.mark.unit
@pytest.mark.no_network
def test_web_page_candidate_is_read_evidence_with_line_coordinates():
    candidate = SourceReferenceCandidate.model_validate(
        _candidate(
            source_kind="web_page",
            document_id=None,
            canonical_url="https://example.test/report",
            locator={"kind": "text_lines", "start_line": 151, "end_line": 220},
            excerpt="Canonical page text observed in this range.",
            metadata={"title": "Quarterly report"},
            encounter_kind="web_read",
        )
    )

    assert candidate.source_kind == "web_page"
    assert candidate.locator == TextLineLocator(start_line=151, end_line=220)
    assert candidate.metadata["title"] == "Quarterly report"


@pytest.mark.unit
@pytest.mark.no_network
def test_external_web_pdf_candidate_is_read_evidence_with_page_coordinates():
    candidate = SourceReferenceCandidate.model_validate(
        _candidate(
            source_kind="web_pdf",
            document_id=None,
            canonical_url="https://example.test/report.pdf",
            locator={"kind": "pdf_page", "page": 3},
            excerpt="The externally fetched PDF's third-page passage.",
            metadata={"title": "Quarterly report"},
            encounter_kind="web_read",
        )
    )

    assert candidate.source_kind == "web_pdf"
    assert candidate.locator == PdfPageLocator(page=3)
    assert candidate.metadata["title"] == "Quarterly report"


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    ("overrides", "error"),
    [
        ({"encounter_kind": "web_search"}, "web_read encounter kind"),
        (
            {"locator": {"kind": "search_result", "provider": "x", "query": "q", "rank": 1}},
            "text line locator",
        ),
        ({"metadata": {"discovery_snippet": True}}, "cannot be marked"),
    ],
)
def test_web_page_candidate_rejects_discovery_or_incompatible_shapes(overrides, error):
    payload = _candidate(
        source_kind="web_page",
        document_id=None,
        canonical_url="https://example.test/report",
        locator={"kind": "text_lines", "start_line": 1, "end_line": 2},
        excerpt="Page text.",
        metadata={"title": "Report"},
        encounter_kind="web_read",
    )
    payload.update(overrides)

    with pytest.raises(ValidationError, match=error):
        SourceReferenceCandidate.model_validate(payload)


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize(
    "payload, error",
    [
        (_candidate(document_id=None), "document sources require document_id"),
        (
            _candidate(
                locator={
                    "kind": "layout_region",
                    "page": 0,
                    "element_type": "page",
                    "extraction_method": "native_text",
                }
            ),
            "greater than or equal to 1",
        ),
        (
            _candidate(
                source_kind="text_document",
                locator={"kind": "pdf_page", "page": 1},
            ),
            "text_document sources require a text locator",
        ),
        (
            _candidate(
                source_kind="user_pasted_text",
                document_id=None,
                source_message_id=42,
                locator={"kind": "character_span", "start_char": 5, "end_char": 5},
                metadata={},
                encounter_kind="user_pasted_text",
                tool_call_id=None,
            ),
            "end_char must be greater than start_char",
        ),
        (
            _candidate(
                source_kind="web_search_result",
                document_id=None,
                canonical_url="https://example.test/report#section",
                locator={
                    "kind": "search_result",
                    "provider": "example-search",
                    "query": "quarterly report",
                    "rank": 1,
                },
                metadata={"title": "Quarterly report", "discovery_snippet": True},
                encounter_kind="web_search",
            ),
            "canonical_url must not contain a fragment",
        ),
        (
            _candidate(
                source_kind="news_search_result",
                document_id=None,
                canonical_url="https://example.test/report",
                locator={
                    "kind": "search_result",
                    "provider": "example-search",
                    "query": "quarterly report",
                    "rank": 1,
                },
                metadata={"title": "Quarterly report"},
                encounter_kind="news_search",
            ),
            "discovery_snippet",
        ),
    ],
)
def test_candidates_reject_invalid_source_shapes(payload, error):
    with pytest.raises(ValidationError, match=error):
        SourceReferenceCandidate.model_validate(payload)


@pytest.mark.unit
@pytest.mark.no_network
def test_persisted_reference_extends_a_validated_candidate():
    reference = SourceReference.model_validate(
        _candidate(
            source_ref_id="ref-1",
            message_id=99,
            idempotency_key="run-1:call-1:0",
            created_at=datetime(2026, 7, 26, tzinfo=timezone.utc),
        )
    )

    assert reference.message_id == 99
    assert reference.source_ref_id == "ref-1"


@pytest.mark.unit
@pytest.mark.no_network
def test_locator_models_preserve_their_own_invariants():
    assert TextLineLocator(start_line=1, end_line=1).kind == "text_lines"
    assert CsvRowLocator(start_row=2, end_row=2).kind == "csv_rows"
    assert CodeLineLocator(start_line=3, end_line=3).kind == "code_lines"
    assert LayoutRegionLocator(
        page=4,
        element_type="table",
        extraction_method="ocr",
    ).kind == "layout_region"

    with pytest.raises(ValidationError, match="end_line"):
        TextLineLocator(start_line=4, end_line=3)
    with pytest.raises(ValidationError, match="text_end"):
        LayoutRegionLocator(
            page=4,
            element_type="table",
            extraction_method="ocr",
            text_start=4,
            text_end=3,
        )


@pytest.mark.unit
@pytest.mark.no_network
def test_layout_locators_reject_invalid_geometry_and_partial_text_spans():
    valid = LayoutRegionLocator(
        page=1,
        element_type="table",
        extraction_method="ocr",
        bbox={"left": 0, "bottom": 0, "right": 10, "top": 20},
    )
    assert valid.bbox.right == 10

    with pytest.raises(ValidationError, match="positive area"):
        LayoutRegionLocator(
            page=1,
            element_type="table",
            extraction_method="ocr",
            bbox={"left": 10, "bottom": 0, "right": 10, "top": 20},
        )
    for invalid in (float("nan"), float("inf"), -float("inf")):
        with pytest.raises(ValidationError, match="finite coordinates"):
            LayoutRegionLocator(
                page=1,
                element_type="table",
                extraction_method="ocr",
                bbox={"left": invalid, "bottom": 0, "right": 10, "top": 20},
            )
    with pytest.raises(ValidationError, match="element_type must not be blank"):
        LayoutRegionLocator(page=1, element_type=" ", extraction_method="ocr")
    with pytest.raises(ValidationError, match="both boundaries"):
        LayoutRegionLocator(
            page=1,
            element_type="text",
            extraction_method="native_text",
            text_start=0,
        )


@pytest.mark.unit
@pytest.mark.no_network
def test_document_sources_need_no_snapshot_but_a_locator_matching_their_kind():
    unpinned = SourceReferenceCandidate.model_validate(_candidate(parse_snapshot_id=None))
    assert unpinned.parse_snapshot_id is None
    with pytest.raises(ValidationError, match="layout-region locator"):
        SourceReferenceCandidate.model_validate(
            _candidate(locator={"kind": "pdf_page", "page": 2})
        )


def _command_output(**overrides):
    payload = {
        "source_kind": "command_output",
        "document_id": None,
        "locator": {"kind": "command_output"},
        "excerpt": "Exit code: 0\nstdout (end):\n12 passed",
        "metadata": {"command": "pytest -q", "network": False},
        "encounter_kind": "command_run",
    }
    payload.update(overrides)
    return _candidate(**payload)


@pytest.mark.unit
@pytest.mark.no_network
def test_command_output_is_a_capture_with_no_document_or_url():
    source = SourceReferenceCandidate.model_validate(_command_output())

    assert source.locator.kind == "command_output"
    for overrides, message in (
        ({"document_id": "document-1"}, "cannot include document"),
        ({"canonical_url": "https://example.com"}, "cannot include document"),
        ({"tool_call_id": None}, "require tool_call_id"),
        ({"encounter_kind": "web_read"}, "command_run encounter"),
        ({"locator": {"kind": "pdf_page", "page": 1}}, "command-output locator"),
        ({"metadata": {"network": False}}, "command"),
        ({"metadata": {"command": "pytest"}}, "whether it had network"),
    ):
        with pytest.raises(ValidationError, match=message):
            SourceReferenceCandidate.model_validate(_command_output(**overrides))


@pytest.mark.unit
@pytest.mark.no_network
@pytest.mark.parametrize("encounter_kind", ["file_read", "file_search"])
def test_workspace_file_encounters_are_document_sources(encounter_kind):
    source = SourceReferenceCandidate.model_validate(
        _candidate(
            source_kind="text_document",
            parse_snapshot_id=None,
            locator={"kind": "text_lines", "start_line": 1, "end_line": 1},
            encounter_kind=encounter_kind,
        )
    )

    assert source.encounter_kind == encounter_kind
