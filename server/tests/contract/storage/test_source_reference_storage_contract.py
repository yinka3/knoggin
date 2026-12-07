import json
from datetime import datetime, timezone

import pytest
from psycopg.errors import CheckViolation

from common.exceptions import SavedWebLinkAlreadyExistsError
from common.schema.source.references import SourceReferenceCandidate
from core.knowledge.db.readers.source_reference_reader import (
    FORGOTTEN_EXCERPT,
    SourceReferenceReader,
)
from core.knowledge.db.writers.document_writer import DocumentWriter
from core.knowledge.db.writers.project_deletion_writer import ProjectDeletionWriter
from core.knowledge.db.writers.session_deletion_writer import SessionDeletionWriter
from core.knowledge.db.writers.source_reference_writer import SourceReferenceWriter
from core.knowledge.documents import DocumentService
from tests.fixtures.fakes import RecordingPostgresClient


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_saved_link_duplicate_has_domain_error(real_postgres_client):
    await _seed_scope(real_postgres_client)
    service = DocumentService.__new__(DocumentService)
    service.project_id = "project-1"
    service._writer = DocumentWriter(real_postgres_client, "project-1")

    first = await service.save_web_link(url="HTTPS://Example.test:443/release")
    with pytest.raises(SavedWebLinkAlreadyExistsError):
        await service.save_web_link(url="https://example.test/release")

    assert first["url"] == "https://example.test/release"
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.saved_web_links WHERE project_id = %s",
        ("project-1",),
    ) == {"count": 1}

DOCUMENT_ID = "00000000-0000-0000-0000-000000000101"
TEXT_DOCUMENT_ID = "00000000-0000-0000-0000-000000000102"
CROSS_PROJECT_DOCUMENT_ID = "00000000-0000-0000-0000-000000000103"
CROSS_PROJECT_SESSION_DOCUMENT_ID = "00000000-0000-0000-0000-000000000104"
DOCUMENT_SNAPSHOT_ID = "00000000-0000-0000-0000-000000000111"
TEXT_DOCUMENT_SNAPSHOT_ID = "00000000-0000-0000-0000-000000000112"
CROSS_PROJECT_SNAPSHOT_ID = "00000000-0000-0000-0000-000000000113"
SOURCE_REF_ID = "00000000-0000-0000-0000-000000000201"
CONTENT_HASH = "b" * 64


def document_candidate(**overrides) -> SourceReferenceCandidate:
    payload = {
        "project_id": "project-1",
        "session_id": "session-1",
        "source_kind": "pdf_document",
        "document_id": DOCUMENT_ID,
        "parse_snapshot_id": DOCUMENT_SNAPSHOT_ID,
        "source_project_id": "project-1",
        "content_hash": CONTENT_HASH,
        "locator": {
            "kind": "layout_region",
            "page": 2,
            "element_type": "page",
            "extraction_method": "native_text",
        },
        "excerpt": "The retrieved second-page passage.",
        "metadata": {"document_name": "report.pdf"},
        "encounter_kind": "document_search",
        "agent_run_id": "run-1",
        "tool_call_id": "call-1",
        "result_position": 0,
    }
    payload.update(overrides)
    return SourceReferenceCandidate.model_validate(payload)


def pasted_text_candidate(**overrides) -> SourceReferenceCandidate:
    payload = {
        "project_id": "project-1",
        "session_id": "session-1",
        "source_kind": "user_pasted_text",
        "source_message_id": 102,
        "content_hash": CONTENT_HASH,
        "locator": {"kind": "character_span", "start_char": 4, "end_char": 22},
        "excerpt": "pasted source text",
        "encounter_kind": "user_pasted_text",
        "agent_run_id": "run-pasted",
        "result_position": 0,
    }
    payload.update(overrides)
    return SourceReferenceCandidate.model_validate(payload)


def text_document_candidate(**overrides) -> SourceReferenceCandidate:
    payload = {
        "project_id": "project-1",
        "session_id": "session-1",
        "source_kind": "text_document",
        "document_id": TEXT_DOCUMENT_ID,
        "parse_snapshot_id": TEXT_DOCUMENT_SNAPSHOT_ID,
        "source_project_id": "project-1",
        "content_hash": "d" * 64,
        "locator": {"kind": "text_lines", "start_line": 4, "end_line": 6},
        "excerpt": "The exact Markdown passage.",
        "metadata": {"document_name": "notes.md"},
        "encounter_kind": "document_read",
        "agent_run_id": "run-text",
        "tool_call_id": "call-text",
        "result_position": 0,
    }
    payload.update(overrides)
    return SourceReferenceCandidate.model_validate(payload)


def document_selection_candidate(**overrides) -> SourceReferenceCandidate:
    return text_document_candidate(
        locator={"kind": "code_lines", "start_line": 4, "end_line": 6},
        excerpt="4: def answer():\n5:     return 42",
        metadata={
            "document_name": "notes.py",
            "relative_path": "docs/notes.py",
            "extension": ".py",
            "selection": True,
        },
        encounter_kind="document_selection",
        agent_run_id="run-selection",
        tool_call_id=None,
        **overrides,
    )


def docx_document_candidate(**overrides) -> SourceReferenceCandidate:
    return text_document_candidate(
        locator={
            "kind": "text_lines",
            "start_line": 4,
            "end_line": 6,
            "section_path": ["Overview"],
        },
        excerpt="Overview\nThe exact Word passage.",
        metadata={"document_name": "overview.docx"},
        agent_run_id="run-docx",
        tool_call_id="call-docx",
        **overrides,
    )


def web_candidate(**overrides) -> SourceReferenceCandidate:
    payload = {
        "project_id": "project-1",
        "session_id": "session-1",
        "source_kind": "web_search_result",
        "canonical_url": "https://example.test/release",
        "content_hash": "c" * 64,
        "locator": {
            "kind": "search_result",
            "provider": "serper",
            "query": "release notes",
            "rank": 1,
        },
        "excerpt": "Exact provider snippet.",
        "metadata": {"title": "Release note", "discovery_snippet": True},
        "encounter_kind": "web_search",
        "agent_run_id": "run-web",
        "tool_call_id": "call-web",
        "result_position": 0,
    }
    payload.update(overrides)
    return SourceReferenceCandidate.model_validate(payload)


def news_candidate(**overrides) -> SourceReferenceCandidate:
    payload = {
        "project_id": "project-1",
        "session_id": "session-1",
        "source_kind": "news_search_result",
        "canonical_url": "https://news.example.test/release",
        "content_hash": "e" * 64,
        "locator": {
            "kind": "search_result",
            "provider": "newsapi",
            "query": "release notes",
            "rank": 1,
        },
        "excerpt": "Exact news-provider snippet.",
        "metadata": {"title": "News release", "discovery_snippet": True},
        "encounter_kind": "news_search",
        "agent_run_id": "run-news",
        "tool_call_id": "call-news",
        "result_position": 0,
    }
    payload.update(overrides)
    return SourceReferenceCandidate.model_validate(payload)


def web_page_candidate(**overrides) -> SourceReferenceCandidate:
    payload = {
        "project_id": "project-1",
        "session_id": "session-1",
        "source_kind": "web_page",
        "canonical_url": "https://example.test/report",
        "content_hash": "f" * 64,
        "locator": {"kind": "text_lines", "start_line": 151, "end_line": 220},
        "excerpt": "Canonical webpage text observed in this exact range.",
        "metadata": {"title": "Research report"},
        "encounter_kind": "web_read",
        "agent_run_id": "run-web-read",
        "tool_call_id": "call-web-read",
        "result_position": 0,
    }
    payload.update(overrides)
    return SourceReferenceCandidate.model_validate(payload)


def web_pdf_candidate(**overrides) -> SourceReferenceCandidate:
    payload = {
        "project_id": "project-1",
        "session_id": "session-1",
        "source_kind": "web_pdf",
        "canonical_url": "https://example.test/report.pdf",
        "content_hash": "a" * 64,
        "locator": {"kind": "pdf_page", "page": 2},
        "excerpt": "Canonical external PDF text observed on page two.",
        "metadata": {"title": "Research report"},
        "encounter_kind": "web_read",
        "agent_run_id": "run-web-pdf-read",
        "tool_call_id": "call-web-pdf-read",
        "result_position": 0,
    }
    payload.update(overrides)
    return SourceReferenceCandidate.model_validate(payload)


def persisted_row(candidate: SourceReferenceCandidate, **overrides):
    row = {
        "source_ref_id": SOURCE_REF_ID,
        "project_id": candidate.project_id,
        "session_id": candidate.session_id,
        "message_id": 101,
        "source_kind": candidate.source_kind,
        "document_id": candidate.document_id,
        "parse_snapshot_id": candidate.parse_snapshot_id,
        "source_project_id": candidate.source_project_id,
        "canonical_url": candidate.canonical_url,
        "source_message_id": candidate.source_message_id,
        "content_hash": candidate.content_hash,
        "locator": candidate.locator.model_dump(mode="json"),
        "excerpt": candidate.excerpt,
        "metadata": candidate.metadata,
        "encounter_kind": candidate.encounter_kind,
        "agent_run_id": candidate.agent_run_id,
        "tool_call_id": candidate.tool_call_id,
        "result_position": candidate.result_position,
        "idempotency_key": SourceReferenceWriter.idempotency_key(candidate, 101),
        "created_at": datetime(2026, 7, 26, tzinfo=timezone.utc),
    }
    row.update(overrides)
    return row


@pytest.mark.storage
@pytest.mark.no_network
async def test_writer_inserts_typed_candidates_through_scoped_assistant_message():
    candidate = document_candidate()
    client = RecordingPostgresClient(fetch_one_results=[persisted_row(candidate)])
    writer = SourceReferenceWriter(client)

    references = await writer.write_for_assistant_message(
        101,
        [candidate],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1"],
    )

    assert [reference.source_ref_id for reference in references] == [SOURCE_REF_ID]
    assert client.transaction_enters == 1
    query, params = client.calls[0][1], client.calls[0][2]
    assert "INSERT INTO public.message_source_refs" in query
    assert "message.role = 'assistant'" in query
    assert "document.project_id = ANY(%s)" in query
    # Refs name a readable document; they are not bound to a parse snapshot.
    assert "document_parse_snapshots" not in query
    assert "document.status <> 'deleted'" not in query
    assert "ON CONFLICT (idempotency_key) DO UPDATE" in query
    assert params[1:4] == ("project-1", "session-1", 101)
    assert params[18] == SourceReferenceWriter.idempotency_key(candidate, 101)
    assert params[-8:] == (
        101,
        "project-1",
        "session-1",
        "ada",
        DOCUMENT_ID,
        DOCUMENT_ID,
        "project-1",
        ["project-1"],
    )


@pytest.mark.storage
@pytest.mark.no_network
async def test_writer_rejects_candidate_scope_mismatch_before_starting_a_transaction():
    client = RecordingPostgresClient()
    writer = SourceReferenceWriter(client)

    with pytest.raises(ValueError, match="candidate scope"):
        await writer.write_for_assistant_message(
            101,
            [document_candidate(session_id="other-session")],
            user_name="ada",
            project_id="project-1",
            session_id="session-1",
            readable_project_ids=["project-1"],
        )

    assert client.calls == []
    assert client.transaction_enters == 0


@pytest.mark.storage
@pytest.mark.no_network
async def test_writer_uses_stable_idempotency_for_tool_and_pasted_origins():
    document = document_candidate()
    pasted = pasted_text_candidate()

    assert SourceReferenceWriter.idempotency_key(document, 101) == (
        SourceReferenceWriter.idempotency_key(document, 101)
    )
    assert SourceReferenceWriter.idempotency_key(document, 101) != (
        SourceReferenceWriter.idempotency_key(document_candidate(result_position=1), 101)
    )
    assert SourceReferenceWriter.idempotency_key(document, 101) != (
        SourceReferenceWriter.idempotency_key(document, 102)
    )
    assert SourceReferenceWriter.idempotency_key(pasted, 101) == (
        SourceReferenceWriter.idempotency_key(pasted, 101)
    )


@pytest.mark.storage
@pytest.mark.no_network
async def test_writer_accepts_server_resolved_document_selection_candidates():
    candidate = document_selection_candidate()
    client = RecordingPostgresClient(fetch_one_results=[persisted_row(candidate)])

    references = await SourceReferenceWriter(client).write_for_assistant_message(
        101,
        [candidate],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1"],
    )

    assert references[0].encounter_kind == "document_selection"
    assert references[0].tool_call_id is None
    assert SourceReferenceWriter.idempotency_key(candidate, 101) == (
        SourceReferenceWriter.idempotency_key(candidate, 101)
    )


@pytest.mark.storage
@pytest.mark.no_network
async def test_reader_returns_only_message_scope_references_in_stable_order():
    candidate = document_candidate()
    client = RecordingPostgresClient(fetch_all_results=[[persisted_row(candidate)]])
    reader = SourceReferenceReader(client)

    references = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert references[0].locator.page == 2
    assert references[0].source_status == "available"
    assert references[0].contributing_message_id == 101
    query, params = client.calls[0][1], client.calls[0][2]
    assert "JOIN public.sessions AS session" in query
    assert "session.user_name = %s" in query
    assert "ORDER BY ref.created_at ASC" in query
    assert params == (101, "project-1", "session-1", "ada")


@pytest.mark.storage
@pytest.mark.no_network
async def test_reader_marks_a_deleted_document_source_historical():
    candidate = document_candidate()
    client = RecordingPostgresClient(
        fetch_all_results=[
            [
                persisted_row(
                    candidate,
                    document_status="deleted",
                    document_content_hash=candidate.content_hash,
                )
            ]
        ]
    )
    reader = SourceReferenceReader(client)

    references = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert references[0].source_status == "historical"


@pytest.mark.storage
@pytest.mark.no_network
async def test_reader_keeps_a_source_current_when_only_its_parse_changed():
    """A reindex of unchanged content does not make the ref stale."""
    candidate = document_candidate()
    client = RecordingPostgresClient(
        fetch_all_results=[
            [
                persisted_row(
                    candidate,
                    parse_snapshot_id=None,
                    document_status="indexed",
                    document_content_hash=candidate.content_hash,
                ),
                persisted_row(candidate, document_status=None, document_content_hash=None),
            ]
        ]
    )

    references = await SourceReferenceReader(client).get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert [reference.source_status for reference in references] == [
        "available",
        "unavailable",
    ]
    assert "document_parse_snapshots" not in client.calls[0][1]


@pytest.mark.storage
@pytest.mark.no_network
async def test_reader_marks_a_replaced_document_version_historical():
    candidate = document_candidate()
    client = RecordingPostgresClient(
        fetch_all_results=[
            [
                persisted_row(
                    candidate,
                    document_status="indexed",
                    document_content_hash="a" * 64,
                )
            ]
        ]
    )
    reader = SourceReferenceReader(client)

    references = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert references[0].source_status == "historical"
    assert references[0].excerpt == candidate.excerpt
    assert "document.content_hash AS document_content_hash" in client.calls[0][1]


@pytest.mark.storage
@pytest.mark.no_network
async def test_reader_marks_web_results_as_search_result_snippets():
    candidate = web_candidate()
    client = RecordingPostgresClient(fetch_all_results=[[persisted_row(candidate)]])
    reader = SourceReferenceReader(client)

    references = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert references[0].source_status == "search_result_snippet"
    assert references[0].canonical_url == "https://example.test/release"


@pytest.mark.storage
@pytest.mark.no_network
async def test_reader_marks_read_web_page_sources_available_without_refetching():
    candidate = web_page_candidate()
    client = RecordingPostgresClient(fetch_all_results=[[persisted_row(candidate)]])
    reader = SourceReferenceReader(client)

    references = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert references[0].source_status == "available"
    assert references[0].canonical_url == "https://example.test/report"
    assert references[0].locator.model_dump(exclude_none=True) == {
        "kind": "text_lines",
        "start_line": 151,
        "end_line": 220,
    }


@pytest.mark.storage
@pytest.mark.no_network
async def test_reader_marks_read_external_pdf_sources_available_without_refetching():
    candidate = web_pdf_candidate()
    client = RecordingPostgresClient(fetch_all_results=[[persisted_row(candidate)]])
    reader = SourceReferenceReader(client)

    references = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert references[0].source_status == "available"
    assert references[0].canonical_url == "https://example.test/report.pdf"
    assert references[0].locator.model_dump(exclude_none=True) == {
        "kind": "pdf_page",
        "page": 2,
    }


@pytest.mark.storage
@pytest.mark.no_network
async def test_episode_reader_traverses_only_episode_message_attachments():
    candidate = document_candidate()
    client = RecordingPostgresClient(fetch_all_results=[[persisted_row(candidate)]])
    reader = SourceReferenceReader(client)

    references = await reader.get_project_episode_source_refs(
        "episode-1",
        user_name="ada",
        project_id="project-1",
    )

    assert references[0].contributing_message_id == 101
    query, params = client.calls[0][1], client.calls[0][2]
    assert "FROM public.episode_messages attachment" in query
    assert "ref.message_id = attachment.message_id" in query
    assert params == ("episode-1", "project-1", "ada")


@pytest.mark.storage
@pytest.mark.no_network
@pytest.mark.parametrize("field", ["episode_id", "user_name", "project_id"])
async def test_project_episode_sources_reject_blank_scope_before_reading(field):
    client = RecordingPostgresClient()
    scope = {"episode_id": "episode-1", "user_name": "ada", "project_id": "project-1"}
    scope[field] = " "

    with pytest.raises(ValueError, match=field):
        await SourceReferenceReader(client).get_project_episode_source_refs(**scope)

    assert client.calls == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_reader_returns_sources_for_one_owned_message():
    candidate = document_candidate()
    client = RecordingPostgresClient(
        fetch_all_results=[[persisted_row(candidate)]],
    )
    reader = SourceReferenceReader(client)

    references = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert references[0].contributing_message_id == 101
    assert "session.user_name = %s" in client.calls[0][1]


@pytest.mark.storage
@pytest.mark.no_network
async def test_reader_returns_an_empty_source_collection_for_an_answer_without_refs():
    client = RecordingPostgresClient(
        fetch_all_results=[[]],
    )
    reader = SourceReferenceReader(client)

    references = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert references == []


@pytest.mark.storage
@pytest.mark.no_network
async def test_episode_reader_deduplicates_retries_but_keeps_other_answers():
    candidate = document_candidate()
    duplicate = persisted_row(
        candidate,
        source_ref_id="00000000-0000-0000-0000-000000000202",
    )
    other_answer = persisted_row(
        candidate,
        source_ref_id="00000000-0000-0000-0000-000000000203",
        message_id=102,
    )
    client = RecordingPostgresClient(
        fetch_all_results=[[persisted_row(candidate), duplicate, other_answer]]
    )
    reader = SourceReferenceReader(client)

    references = await reader.get_project_episode_source_refs(
        "episode-1",
        user_name="ada",
        project_id="project-1",
    )

    assert [reference.contributing_message_id for reference in references] == [101, 102]


async def _seed_scope(real_postgres_client):
    await real_postgres_client.execute(
        """
        INSERT INTO public.sessions (session_id, user_name, project_id)
        VALUES ('session-1', 'ada', 'project-1')
        """
    )
    await real_postgres_client.execute(
        """
        INSERT INTO public.messages (
            user_name, session_id, message_id, project_id, role, content
        )
        VALUES
            ('ada', 'session-1', 101, 'project-1', 'assistant', 'Answer'),
            ('ada', 'session-1', 102, 'project-1', 'user', 'Pasted text')
        """
    )
    await real_postgres_client.execute(
        """
        INSERT INTO public.project_documents (
            document_id, project_id,
            original_name, relative_path, extension, size_bytes, content_hash
        )
        VALUES (
            %s, 'project-1',
            'report.pdf', '/report.pdf', '.pdf', 10, %s
        )
        """,
        (DOCUMENT_ID, CONTENT_HASH),
    )
    await real_postgres_client.execute(
        """
        INSERT INTO public.project_documents (
            document_id, project_id,
            original_name, relative_path, extension, size_bytes, content_hash
        )
        VALUES (
            %s, 'project-1',
            'notes.md', '/notes.md', '.md', 10, %s
        )
        """,
        (TEXT_DOCUMENT_ID, "d" * 64),
    )
    await _seed_parse_snapshot(
        real_postgres_client,
        document_id=DOCUMENT_ID,
        snapshot_id=DOCUMENT_SNAPSHOT_ID,
        content_hash=CONTENT_HASH,
    )
    await _seed_parse_snapshot(
        real_postgres_client,
        document_id=TEXT_DOCUMENT_ID,
        snapshot_id=TEXT_DOCUMENT_SNAPSHOT_ID,
        content_hash="d" * 64,
    )


async def _seed_parse_snapshot(
    real_postgres_client,
    *,
    document_id: str,
    snapshot_id: str,
    content_hash: str,
) -> None:
    await real_postgres_client.execute(
        """
        INSERT INTO public.document_parse_snapshots (
            snapshot_id, document_id, source_content_hash,
            parser_name, parser_version, parser_fingerprint, snapshot
        )
        VALUES (%s, %s, %s, 'test-parser', 'test', %s, %s::jsonb)
        """,
        (
            snapshot_id,
            document_id,
            content_hash,
            "a" * 64,
            json.dumps(
                {
                    "schema_version": 1,
                    "text": "captured source text",
                    "structure": {},
                    "parser": {
                        "name": "test-parser",
                        "version": "test",
                        "fingerprint": "a" * 64,
                    },
                    "pages": [],
                }
            ),
        ),
    )
    await real_postgres_client.execute(
        """
        UPDATE public.project_documents
        SET current_snapshot_id = %s, status = 'indexed'
        WHERE document_id = %s
        """,
        (snapshot_id, document_id),
    )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_retained_web_source_can_be_bookmarked_after_session_deletion(
    real_postgres_client,
):
    await _seed_scope(real_postgres_client)
    source = (
        await SourceReferenceWriter(real_postgres_client).write_for_assistant_message(
            101, [web_candidate()], user_name="ada", project_id="project-1",
            session_id="session-1", readable_project_ids=["project-1"],
        )
    )[0]
    await SessionDeletionWriter(real_postgres_client).delete_session(
        user_name="ada", session_id="session-1",
    )
    reader = SourceReferenceReader(real_postgres_client)
    retained = await reader.get_source_reference(
        source.source_ref_id, user_name="ada", project_id="project-1",
        session_id="session-1",
    )

    assert retained is not None
    assert retained.canonical_url == "https://example.test/release"
    assert await reader.get_source_reference(
        source.source_ref_id, user_name="other", project_id="project-1",
        session_id="session-1",
    ) is None
    assert await reader.get_source_reference(
        source.source_ref_id, user_name="ada", project_id="project-1",
        session_id="other-session",
    ) is None

    service = DocumentService.__new__(DocumentService)
    service.project_id = "project-1"
    service._writer = DocumentWriter(real_postgres_client, "project-1")
    link = await service.promote_source(retained)

    assert link["url"] == "https://example.test/release"
    assert link["title"] == "Release note"
    # The bookmark says which answer's source it came from.
    assert link["source_ref_id"] == source.source_ref_id
    assert await real_postgres_client.fetch_one(
        "SELECT status FROM public.sessions WHERE session_id = 'session-1'"
    ) == {"status": "deleted"}
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.saved_web_links WHERE project_id = 'project-1'"
    ) == {"count": 1}

    # Forgetting that answer clears the origin; the user's bookmark stays.
    await real_postgres_client.execute(
        "DELETE FROM public.messages WHERE message_id = 101 AND project_id = 'project-1'"
    )
    assert await real_postgres_client.fetch_one(
        "SELECT url, source_ref_id FROM public.saved_web_links WHERE project_id = 'project-1'"
    ) == {"url": "https://example.test/release", "source_ref_id": None}


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_document_tombstone_preserves_message_provenance(
    real_postgres_client,
):
    await _seed_scope(real_postgres_client)
    writer = SourceReferenceWriter(real_postgres_client)
    reader = SourceReferenceReader(real_postgres_client)

    document = document_candidate()
    first = await writer.write_for_assistant_message(
        101,
        [document],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1"],
    )
    retried = await writer.write_for_assistant_message(
        101,
        [document],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1"],
    )

    assert first[0].source_ref_id == retried[0].source_ref_id
    assert (
        len(
            await reader.get_message_source_refs(
                101,
                user_name="ada",
                project_id="project-1",
                session_id="session-1",
            )
        )
        == 1
    )

    deleted = await DocumentWriter(real_postgres_client, "project-1").delete_document(
        document_id=DOCUMENT_ID,
    )
    assert deleted is not None
    assert deleted["status"] == "deleted"
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.message_source_refs"
    ) == {"count": 1}
    sources = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )
    assert sources[0].source_status == "historical"


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_saves_captured_document_encounter_after_tombstone(
    real_postgres_client,
):
    await _seed_scope(real_postgres_client)
    candidate = document_candidate()
    deleted = await DocumentWriter(real_postgres_client, "project-1").delete_document(
        document_id=DOCUMENT_ID,
    )

    references = await SourceReferenceWriter(
        real_postgres_client
    ).write_for_assistant_message(
        101,
        [candidate],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1"],
    )
    sources = await SourceReferenceReader(real_postgres_client).get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert deleted is not None
    assert references[0].content_hash == candidate.content_hash
    assert sources[0].source_status == "historical"
    assert sources[0].excerpt == candidate.excerpt


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_provenance_uses_captured_cross_project_document_scope(
    real_postgres_client,
):
    await _seed_scope(real_postgres_client)
    await real_postgres_client.execute(
        """
        INSERT INTO public.sessions (session_id, user_name, project_id)
        VALUES ('session-2', 'ada', 'project-2')
        """
    )
    await real_postgres_client.execute(
        """
        INSERT INTO public.project_documents (
            document_id, project_id,
            original_name, relative_path, extension, size_bytes, content_hash
        ) VALUES (
            %s, 'project-2',
            'shared.pdf', '/shared.pdf', '.pdf', 10, %s
        )
        """,
        (CROSS_PROJECT_DOCUMENT_ID, "e" * 64),
    )
    await _seed_parse_snapshot(
        real_postgres_client,
        document_id=CROSS_PROJECT_DOCUMENT_ID,
        snapshot_id=CROSS_PROJECT_SNAPSHOT_ID,
        content_hash="e" * 64,
    )
    writer = SourceReferenceWriter(real_postgres_client)
    reader = SourceReferenceReader(real_postgres_client)
    readable_scope = ["project-1", "project-2"]
    shared = document_candidate(
        document_id=CROSS_PROJECT_DOCUMENT_ID,
        parse_snapshot_id=CROSS_PROJECT_SNAPSHOT_ID,
        source_project_id="project-2",
        content_hash="e" * 64,
    )

    references = await writer.write_for_assistant_message(
        101,
        [shared],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=readable_scope,
    )

    assert references[0].project_id == "project-1"
    assert references[0].source_project_id == "project-2"
    presented = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )
    assert presented[0].source_project_id == "project-2"
    assert presented[0].source_status == "available"
    with pytest.raises(ValueError, match="captured readable scope"):
        await writer.write_for_assistant_message(
            101,
            [shared],
            user_name="ada",
            project_id="project-1",
            session_id="session-1",
            readable_project_ids=["project-1"],
        )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_preserves_cross_project_provenance_after_source_deletion(
    real_postgres_client,
):
    await _seed_scope(real_postgres_client)
    await real_postgres_client.execute(
        """
        INSERT INTO public.sessions (session_id, user_name, project_id)
        VALUES ('session-2', 'ada', 'project-2')
        """
    )
    await real_postgres_client.execute(
        """
        INSERT INTO public.project_documents (
            document_id, project_id,
            original_name, relative_path, extension, size_bytes, content_hash
        ) VALUES (
            %s, 'project-2',
            'shared.pdf', '/shared.pdf', '.pdf', 10, %s
        )
        """,
        (CROSS_PROJECT_DOCUMENT_ID, "e" * 64),
    )
    await _seed_parse_snapshot(
        real_postgres_client,
        document_id=CROSS_PROJECT_DOCUMENT_ID,
        snapshot_id=CROSS_PROJECT_SNAPSHOT_ID,
        content_hash="e" * 64,
    )
    candidate = document_candidate(
        document_id=CROSS_PROJECT_DOCUMENT_ID,
        parse_snapshot_id=CROSS_PROJECT_SNAPSHOT_ID,
        source_project_id="project-2",
        content_hash="e" * 64,
    )
    writer = SourceReferenceWriter(real_postgres_client)
    await writer.write_for_assistant_message(
        101,
        [candidate],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1", "project-2"],
    )

    deleted = await ProjectDeletionWriter(real_postgres_client).delete_project(
        user_name="ada",
        project_id="project-2",
    )
    sources = await SourceReferenceReader(real_postgres_client).get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert deleted is not None
    assert deleted["entities"] == 0
    assert deleted["projects"] == 1
    assert len(sources) == 1
    assert sources[0].document_id == CROSS_PROJECT_DOCUMENT_ID
    assert sources[0].source_project_id == "project-2"
    assert sources[0].excerpt == candidate.excerpt
    assert sources[0].source_status == "unavailable"


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_marks_replaced_document_provenance_historical(
    real_postgres_client,
):
    await _seed_scope(real_postgres_client)
    document = document_candidate()
    replacement_snapshot_id = "00000000-0000-0000-0000-000000000114"
    await real_postgres_client.execute(
        "UPDATE public.project_documents SET content_hash = %s WHERE document_id = %s",
        ("a" * 64, DOCUMENT_ID),
    )
    await _seed_parse_snapshot(
        real_postgres_client,
        document_id=DOCUMENT_ID,
        snapshot_id=replacement_snapshot_id,
        content_hash="a" * 64,
    )
    references = await SourceReferenceWriter(
        real_postgres_client
    ).write_for_assistant_message(
        101,
        [document],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1"],
    )

    sources = await SourceReferenceReader(real_postgres_client).get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert references[0].content_hash == document.content_hash
    assert sources[0].source_status == "historical"
    assert sources[0].excerpt == document.excerpt


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_reindexed_unchanged_document_keeps_its_refs_current(
    real_postgres_client,
):
    await _seed_scope(real_postgres_client)
    reparsed_snapshot_id = "00000000-0000-0000-0000-000000000115"
    await _seed_parse_snapshot(
        real_postgres_client,
        document_id=DOCUMENT_ID,
        snapshot_id=reparsed_snapshot_id,
        content_hash=CONTENT_HASH,
    )
    pinned = document_candidate()
    unpinned = document_candidate(parse_snapshot_id=None, tool_call_id="call-2")
    references = await SourceReferenceWriter(
        real_postgres_client
    ).write_for_assistant_message(
        101,
        [pinned, unpinned],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1"],
    )
    # A new parser version reindexes the same content.
    await real_postgres_client.execute(
        "UPDATE public.project_documents SET current_snapshot_id = %s "
        "WHERE document_id = %s",
        (reparsed_snapshot_id, DOCUMENT_ID),
    )

    sources = await SourceReferenceReader(real_postgres_client).get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert references[1].parse_snapshot_id is None
    assert [source.source_status for source in sources] == ["available", "available"]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_stores_workspace_file_and_command_output_sources(
    real_postgres_client,
):
    await _seed_scope(real_postgres_client)
    file_read = document_candidate(
        source_kind="text_document",
        parse_snapshot_id=None,
        locator={"kind": "text_lines", "start_line": 3, "end_line": 4},
        encounter_kind="file_read",
        tool_call_id="call-file",
    )
    command = SourceReferenceCandidate.model_validate({
        "project_id": "project-1",
        "session_id": "session-1",
        "source_kind": "command_output",
        "content_hash": "b" * 64,
        "locator": {"kind": "command_output"},
        "excerpt": "Exit code: 0\nstdout (end):\n12 passed",
        "metadata": {"command": "pytest -q", "network": False, "exit_code": 0},
        "encounter_kind": "command_run",
        "agent_run_id": "run-1",
        "tool_call_id": "call-command",
        "result_position": 0,
        "cited": True,
    })
    await SourceReferenceWriter(real_postgres_client).write_for_assistant_message(
        101,
        [file_read, command],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1"],
    )
    # The file changes on disk after the answer read it.
    await real_postgres_client.execute(
        "UPDATE public.project_documents SET content_hash = %s WHERE document_id = %s",
        ("c" * 64, DOCUMENT_ID),
    )

    sources = await SourceReferenceReader(real_postgres_client).get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )

    assert [(source.source_kind, source.source_status) for source in sources] == [
        ("text_document", "historical"),
        ("command_output", "available"),
    ]
    # Whether the answer relied on a source survives the round trip.
    assert [source.cited for source in sources] == [False, True]

    with pytest.raises(CheckViolation):
        await real_postgres_client.execute(
            """
            INSERT INTO public.message_source_refs (
                source_ref_id, project_id, session_id, message_id, source_kind,
                content_hash, locator, excerpt, metadata,
                encounter_kind, agent_run_id, tool_call_id, result_position,
                idempotency_key
            ) VALUES (
                '00000000-0000-0000-0000-000000000207',
                'project-1', 'session-1', 101, 'command_output', %s,
                '{"kind":"command_output"}', 'Exit code: 0', '{"command":"make"}',
                'command_run', 'run-invalid', 'call-invalid', 0, 'command-without-network'
            )
            """,
            ("b" * 64,),
        )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_exposes_all_source_families_on_answer_and_episode(
    real_postgres_client,
):
    await _seed_scope(real_postgres_client)
    writer = SourceReferenceWriter(real_postgres_client)
    reader = SourceReferenceReader(real_postgres_client)
    candidates = [
        document_candidate(),
        text_document_candidate(),
        docx_document_candidate(),
        pasted_text_candidate(),
        web_candidate(),
        news_candidate(),
        web_page_candidate(),
        web_pdf_candidate(),
    ]

    await writer.write_for_assistant_message(
        101,
        candidates,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1"],
    )
    await real_postgres_client.execute(
        """
        INSERT INTO public.episodes (
            episode_id, project_id, summary, source_message_count
        )
        VALUES ('episode-1', 'project-1', 'Summary', 1)
        """
    )
    await real_postgres_client.execute(
        """
        INSERT INTO public.episode_messages (
            episode_id, project_id, session_id, message_id, message_position
        )
        VALUES ('episode-1', 'project-1', 'session-1', 101, 0)
        """
    )

    message_sources = await reader.get_message_source_refs(
        101,
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
    )
    episode_sources = await reader.get_project_episode_source_refs(
        "episode-1",
        user_name="ada",
        project_id="project-1",
    )

    assert [source.source_kind for source in message_sources] == [
        "pdf_document",
        "text_document",
        "text_document",
        "user_pasted_text",
        "web_search_result",
        "news_search_result",
        "web_page",
        "web_pdf",
    ]
    assert [source.source_status for source in message_sources[-4:]] == [
        "search_result_snippet",
        "search_result_snippet",
        "available",
        "available",
    ]
    assert [source.contributing_message_id for source in episode_sources] == [101] * 8

    await real_postgres_client.execute(
        "DELETE FROM public.messages "
        "WHERE message_id = 101 AND project_id = 'project-1'"
    )
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.message_source_refs"
    ) == {"count": 0}
    assert (
        await reader.get_project_episode_source_refs(
            "episode-1",
            user_name="ada",
            project_id="project-1",
        )
        == []
    )


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_real_postgres_enforces_source_shape_without_source_document_fk(
    real_postgres_client,
):
    await _seed_scope(real_postgres_client)
    await real_postgres_client.execute(
        """
        INSERT INTO public.sessions (session_id, user_name, project_id)
        VALUES ('session-2', 'ada', 'project-2')
        """
    )
    await real_postgres_client.execute(
        """
        INSERT INTO public.messages (
            user_name, session_id, message_id, project_id, role, content
        )
        VALUES ('ada', 'session-2', 201, 'project-2', 'assistant', 'Answer')
        """
    )
    valid_locator = (
        '{"kind":"layout_region","page":2,"element_type":"page",'
        '"extraction_method":"native_text"}'
    )
    valid_metadata = '{"document_name":"report.pdf"}'

    with pytest.raises(CheckViolation):
        await real_postgres_client.execute(
            """
            INSERT INTO public.message_source_refs (
                source_ref_id, project_id, session_id, message_id, source_kind,
                document_id, parse_snapshot_id, source_project_id, content_hash, locator, excerpt, metadata,
                encounter_kind, agent_run_id, tool_call_id, result_position,
                idempotency_key
            )
            VALUES (
                '00000000-0000-0000-0000-000000000202',
                'project-1', 'session-1', 101, 'pdf_document', %s, %s, 'project-1', %s,
                '"page 2"', 'excerpt', %s,
                'document_search', 'run-invalid', 'call-invalid', 0,
                'invalid-shape'
            )
            """,
            (DOCUMENT_ID, DOCUMENT_SNAPSHOT_ID, CONTENT_HASH, valid_metadata),
        )

    with pytest.raises(CheckViolation):
        await real_postgres_client.execute(
            """
            INSERT INTO public.message_source_refs (
                source_ref_id, project_id, session_id, message_id, source_kind,
                canonical_url, content_hash, locator, excerpt, metadata,
                encounter_kind, agent_run_id, tool_call_id, result_position,
                idempotency_key
            ) VALUES (
                '00000000-0000-0000-0000-000000000204',
                'project-1', 'session-1', 101, 'web_search_result',
                'https://example.com/result', %s,
                '{"kind":"search_result","provider":"web","query":"source","rank":1}',
                'excerpt', '{"title":"Result"}',
                'web_search', 'run-invalid', 'call-invalid', 0,
                'invalid-search-discovery'
            )
            """,
            (CONTENT_HASH,),
        )

    # A NULL in the check must fail it, not pass it.
    with pytest.raises(CheckViolation):
        await real_postgres_client.execute(
            """
            INSERT INTO public.message_source_refs (
                source_ref_id, project_id, session_id, message_id, source_kind,
                content_hash, locator, excerpt, metadata,
                encounter_kind, agent_run_id, tool_call_id, result_position,
                idempotency_key
            ) VALUES (
                '00000000-0000-0000-0000-000000000206',
                'project-1', 'session-1', 101, 'web_page', %s,
                '{"kind":"text_lines","start_line":1,"end_line":1}',
                'excerpt', '{}', 'web_read', 'run-invalid', 'call-invalid', 0,
                'invalid-web-page-url'
            )
            """,
            (CONTENT_HASH,),
        )

    with pytest.raises(CheckViolation):
        await real_postgres_client.execute(
            """
            INSERT INTO public.message_source_refs (
                source_ref_id, project_id, session_id, message_id, source_kind,
                canonical_url, content_hash, locator, excerpt, metadata,
                encounter_kind, agent_run_id, tool_call_id, result_position,
                idempotency_key
            ) VALUES (
                '00000000-0000-0000-0000-000000000205',
                'project-1', 'session-1', 101, 'web_search_result',
                'https://example.com/result', %s,
                '{"kind":"search_result","provider":"web","query":"source","rank":1}',
                'excerpt', '{"discovery_snippet":true}',
                'web_search', 'run-invalid', 'call-invalid', 0,
                'invalid-search-title'
            )
            """,
            (CONTENT_HASH,),
        )

    await real_postgres_client.execute(
        """
        INSERT INTO public.message_source_refs (
                source_ref_id, project_id, session_id, message_id, source_kind,
                document_id, parse_snapshot_id, source_project_id, content_hash, locator, excerpt, metadata,
            encounter_kind, agent_run_id, tool_call_id, result_position,
            idempotency_key
        )
        VALUES (
            '00000000-0000-0000-0000-000000000203',
                'project-2', 'session-2', 201, 'pdf_document', %s, NULL, 'project-2', %s, %s,
            'excerpt', %s, 'document_search', 'run-cross-project',
            'call-cross-project', 0, 'cross-project-document'
        )
        """,
        (
            DOCUMENT_ID,
            CONTENT_HASH,
            valid_locator,
            valid_metadata,
        ),
    )
    await real_postgres_client.execute(
        "DELETE FROM public.message_source_refs WHERE source_ref_id = %s",
        ("00000000-0000-0000-0000-000000000203",),
    )

    writer = SourceReferenceWriter(real_postgres_client)
    await writer.write_for_assistant_message(
        101,
        [pasted_text_candidate()],
        user_name="ada",
        project_id="project-1",
        session_id="session-1",
        readable_project_ids=["project-1"],
    )
    await real_postgres_client.execute(
        "DELETE FROM public.messages "
        "WHERE message_id = 102 AND project_id = 'project-1'"
    )
    assert await real_postgres_client.fetch_one(
        "SELECT count(*) AS count FROM public.message_source_refs"
    ) == {"count": 0}


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.no_network
async def test_forgotten_messages_leave_no_text_in_sources_before_erasure(real_postgres_client):
    client = real_postgres_client  # project-1 for ada is seeded
    await client.execute(
        "INSERT INTO public.sessions (session_id, user_name, project_id) "
        "VALUES ('session-1', 'ada', 'project-1')"
    )
    await client.execute(
        "INSERT INTO public.messages (user_name, session_id, message_id, project_id, role, content) "
        "VALUES ('ada', 'session-1', 102, 'project-1', 'user', 'See: pasted source text'), "
        "('ada', 'session-1', 103, 'project-1', 'assistant', 'Answer quoting it'), "
        "('ada', 'session-1', 104, 'project-1', 'assistant', 'Answer from the web')"
    )
    writer = SourceReferenceWriter(client)
    scope = {"user_name": "ada", "project_id": "project-1", "session_id": "session-1",
             "readable_project_ids": ["project-1"]}
    pasted, quoted_page = await writer.write_for_assistant_message(
        103, [pasted_text_candidate(), web_page_candidate()], **scope
    )
    [page] = await writer.write_for_assistant_message(
        104, [web_page_candidate(agent_run_id="run-other")], **scope
    )
    reader = SourceReferenceReader(client)
    read = {"user_name": "ada", "project_id": "project-1", "session_id": "session-1"}

    async def forget(message_id):
        await client.execute(
            "UPDATE public.messages SET lifecycle_state = 'forgotten', forgotten_at = now() "
            "WHERE message_id = %s",
            (message_id,),
        )

    # The user forgets the message they pasted text into.
    await forget(102)
    excerpts = {
        ref.source_kind: ref.excerpt for ref in await reader.get_message_source_refs(103, **read)
    }
    assert excerpts == {"user_pasted_text": FORGOTTEN_EXCERPT, "web_page": quoted_page.excerpt}
    assert await reader.get_source_reference(str(pasted.source_ref_id), **read) is None
    assert await reader.get_source_reference(str(quoted_page.source_ref_id), **read) is not None

    # The user forgets an answer: its sources go with it.
    assert len(await reader.get_message_source_refs(104, **read)) == 1
    await forget(104)
    assert await reader.get_message_source_refs(104, **read) == []
    assert await reader.get_source_reference(str(page.source_ref_id), **read) is None
