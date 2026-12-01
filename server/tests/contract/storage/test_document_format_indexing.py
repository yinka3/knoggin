import asyncio
import hashlib

import pytest

from core.knowledge.documents import DocumentService, ProjectFilesystemFactory
from core.knowledge.documents import extraction as document_extraction
from core.knowledge.documents.extraction import (
    DocumentParseSnapshot,
    DocumentSnapshotPage,
    LayoutRegion,
)
from tests.fixtures.documents import (
    build_docx_bytes,
    build_notebook_bytes,
    build_pdf_bytes,
    build_png_bytes,
)


class DeterministicDocumentEmbedding:
    async def encode(self, values):
        return [[float(index % 7) / 7 for index in range(768)] for _ in values]


class TokenBoundDocumentEmbedding(DeterministicDocumentEmbedding):
    def __init__(self):
        self.encoded_parts = []

    def split_for_embedding(self, value):
        return [value[index : index + 80] for index in range(0, len(value), 80)]

    async def encode(self, values):
        assert all(len(value) <= 80 for value in values)
        self.encoded_parts.extend(values)
        return await super().encode(values)


def _document_service(real_postgres_client, tmp_path):
    return DocumentService(
        project_id="project-1",
        postgres_client=real_postgres_client,
        embedding_service=DeterministicDocumentEmbedding(),
        document_rerank_enabled=False,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )


def _document_samples():
    return [
        (
            "notes.txt",
            b"First line\nSecond line\n",
            [
                {
                    "content": "First line\nSecond line",
                    "chunk_kind": "text",
                    "start_line": 1,
                    "end_line": 2,
                }
            ],
        ),
        (
            "launch.md",
            b"# Overview\nAlpha\n\n## Risks\nBeta\n",
            [
                {
                    "content": "# Overview\nAlpha",
                    "chunk_kind": "text",
                    "start_line": 1,
                    "end_line": 2,
                    "section_path": ["Overview"],
                },
                {
                    "content": "## Risks\nBeta",
                    "chunk_kind": "text",
                    "start_line": 4,
                    "end_line": 5,
                    "section_path": ["Overview", "Risks"],
                },
            ],
        ),
        (
            "metrics.csv",
            b"name,value\nalpha,1\nbeta,2\n",
            [
                {
                    "content": "name,value\nalpha,1\nbeta,2",
                    "chunk_kind": "csv",
                    "start_row": 1,
                    "end_row": 2,
                }
            ],
        ),
        (
            "launch.py",
            b"def alpha():\n    return 1\n\nclass Beta:\n    pass\n",
            [
                {
                    "content": "def alpha():\n    return 1",
                    "language": "python",
                    "chunk_kind": "code",
                    "symbol_name": "alpha",
                    "start_line": 1,
                    "end_line": 3,
                },
                {
                    "content": "class Beta:\n    pass",
                    "language": "python",
                    "chunk_kind": "code",
                    "symbol_name": "Beta",
                    "start_line": 4,
                    "end_line": 5,
                },
            ],
        ),
        (
            "analysis.ipynb",
            build_notebook_bytes(),
            [
                {
                    "content": "# Launch notes\nDeterministic notebook text.",
                    "language": "notebook",
                    "chunk_kind": "notebook_markdown",
                    "symbol_name": "cell 1",
                    "start_line": 2,
                    "end_line": 3,
                },
                {
                    "content": "def launch():\n    return 'ready'",
                    "language": "notebook",
                    "chunk_kind": "notebook_code",
                    "symbol_name": "cell 2",
                    "start_line": 6,
                    "end_line": 7,
                },
            ],
        ),
        (
            "brief.pdf",
            build_pdf_bytes("Alpha page.", "Beta page."),
            [
                {"content": "Alpha page.", "chunk_kind": "text", "page_number": 1},
                {"content": "Beta page.", "chunk_kind": "text", "page_number": 2},
            ],
        ),
        (
            "brief.docx",
            build_docx_bytes(
                [
                    ("Overview", 1),
                    ("Alpha paragraph.", None),
                    ("Risks", 2),
                    ("Beta paragraph.", None),
                ]
            ),
            [
                {
                    # Docling renders Word "Heading 1" as "##" ("#" is the title).
                    "content": "## Overview\n\nAlpha paragraph.",
                    "chunk_kind": "text",
                    "section_path": ["Overview"],
                    "start_line": 1,
                    "end_line": 3,
                },
                {
                    "content": "### Risks\n\nBeta paragraph.",
                    "chunk_kind": "text",
                    "section_path": ["Overview", "Risks"],
                    "start_line": 5,
                    "end_line": 7,
                },
            ],
        ),
        (
            "scan.png",
            build_png_bytes(),
            [
                {
                    "content": "Launch ready.\nProceed now.",
                    "chunk_kind": "text",
                    "start_line": 1,
                    "end_line": 2,
                }
            ],
        ),
    ]


def _structured_parse_snapshot(content: bytes, extension: str) -> DocumentParseSnapshot:
    if extension == ".pdf":
        return DocumentParseSnapshot(
            text="Alpha page.\n\nBeta page.",
            structure={"pages": {"1": {}, "2": {}}},
            parser_name="docling",
            parser_version="test",
            parser_fingerprint="a" * 64,
            pages=(
                DocumentSnapshotPage(
                    page_number=1,
                    text="Alpha page.",
                    regions=(
                        LayoutRegion(
                            page_number=1,
                            element_type="text",
                            extraction_method="native_text",
                        ),
                    ),
                ),
                DocumentSnapshotPage(
                    page_number=2,
                    text="Beta page.",
                    regions=(
                        LayoutRegion(
                            page_number=2,
                            element_type="text",
                            extraction_method="ocr",
                        ),
                    ),
                ),
            ),
        )
    if extension == ".docx":
        return DocumentParseSnapshot(
            text="# Overview\n\nAlpha paragraph.\n\n## Risks\n\nBeta paragraph.",
            structure={"texts": [{"label": "section_header"}]},
            parser_name="docling",
            parser_version="test",
            parser_fingerprint="a" * 64,
        )
    raise AssertionError(f"unexpected structured format {extension}")


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.requires_pgvector
@pytest.mark.no_network
async def test_representative_document_formats_publish_durable_located_chunks(
    real_postgres_client,
    monkeypatch,
    tmp_path,
):
    monkeypatch.setattr(
        document_extraction.pytesseract,
        "image_to_string",
        lambda _: "Launch ready.\nProceed now.\n",
    )
    monkeypatch.setattr(
        document_extraction,
        "_extract_docling_snapshot",
        _structured_parse_snapshot,
    )
    service = DocumentService(
        project_id="project-1",
        postgres_client=real_postgres_client,
        embedding_service=DeterministicDocumentEmbedding(),
        document_rerank_enabled=False,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )

    for original_name, content, expected_chunks in _document_samples():
        indexed = await service.submit_document(
            content=content,
            original_name=original_name,
        )

        assert indexed["status"] == "indexed"
        assert indexed["content_hash"] == hashlib.sha256(content).hexdigest()
        assert indexed["chunk_count"] == len(expected_chunks)

        snapshot_row = await real_postgres_client.fetch_one(
            """
            SELECT source_content_hash, parser_name, snapshot ->> 'text' AS text
            FROM public.document_parse_snapshots
            WHERE snapshot_id = %s
            """,
            (indexed["current_snapshot_id"],),
        )
        assert snapshot_row["text"].strip()
        assert snapshot_row["source_content_hash"] == indexed["content_hash"]
        if original_name.endswith((".pdf", ".docx")):
            assert snapshot_row["parser_name"] == "docling"

        chunk_rows = await real_postgres_client.fetch_all(
            """
            SELECT
                content, language, chunk_kind, symbol_name, page_number,
                start_line, end_line, start_row, end_row, section_path,
                start_paragraph, end_paragraph, layout_region
            FROM public.document_chunks
            WHERE document_id = %s
            ORDER BY chunk_index
            """,
            (indexed["document_id"],),
        )
        for actual, expected in zip(chunk_rows, expected_chunks, strict=True):
            assert actual == {**actual, **expected}
        if original_name.endswith(".pdf"):
            assert [row["layout_region"]["kind"] for row in chunk_rows] == [
                "layout_region",
                "layout_region",
            ]


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.requires_pgvector
@pytest.mark.no_network
async def test_failed_extraction_publishes_no_partial_derived_document_state(
    real_postgres_client,
    tmp_path,
):
    service = DocumentService(
        project_id="project-1",
        postgres_client=real_postgres_client,
        embedding_service=DeterministicDocumentEmbedding(),
        document_rerank_enabled=False,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )

    result = await service.submit_document(
        content=b"not-json",
        original_name="broken.ipynb",
    )
    assert result["status"] == "failed"
    assert result["error_message"] == "Notebook is not valid JSON"

    document = await real_postgres_client.fetch_one(
        """
        SELECT document_id, status, error_message
        FROM public.project_documents
        WHERE project_id = 'project-1' AND original_name = 'broken.ipynb'
        """
    )
    assert document["status"] == "failed"
    assert document["error_message"] == "Notebook is not valid JSON"
    assert result["document_id"] == str(document["document_id"])
    assert (
        await real_postgres_client.fetch_all(
            "SELECT chunk_id FROM public.document_chunks WHERE document_id = %s",
            (document["document_id"],),
        )
        == []
    )
    assert await real_postgres_client.fetch_one(
        """
        SELECT snapshot_id
        FROM public.document_parse_snapshots
        WHERE document_id = %s
        """,
        (document["document_id"],),
    ) is None


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.requires_pgvector
@pytest.mark.no_network
async def test_long_document_chunk_indexes_all_embedding_parts(
    real_postgres_client, tmp_path
):
    embedding = TokenBoundDocumentEmbedding()
    service = DocumentService(
        project_id="project-1",
        postgres_client=real_postgres_client,
        embedding_service=embedding,
        document_rerank_enabled=False,
        filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
    )
    indexed = await service.submit_document(
        content=("dense source " * 30).encode("utf-8"),
        original_name="dense.md",
    )

    assert indexed["status"] == "indexed"
    assert indexed["chunk_count"] == 1
    row = await real_postgres_client.fetch_one(
        """
        SELECT content, vector_dims(embedding) AS dimensions
        FROM public.document_chunks WHERE document_id = %s
        """,
        (indexed["document_id"],),
    )
    assert len(embedding.encoded_parts) > 1
    assert "".join(embedding.encoded_parts) == row["content"]
    assert row["dimensions"] == 768


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.requires_pgvector
@pytest.mark.no_network
async def test_concurrent_same_path_upload_keeps_postgres_and_source_consistent(
    real_postgres_client,
    tmp_path,
    monkeypatch,
):
    service = _document_service(real_postgres_client, tmp_path)
    insert_started = asyncio.Event()
    release_insert = asyncio.Event()
    real_insert = service._writer.insert_document

    async def delayed_insert(**kwargs):
        insert_started.set()
        await release_insert.wait()
        return await real_insert(**kwargs)

    monkeypatch.setattr(service._writer, "insert_document", delayed_insert)
    first = asyncio.create_task(
        service.submit_document(content=b"first version", original_name="same.md")
    )
    await asyncio.wait_for(insert_started.wait(), 5)
    second = asyncio.create_task(
        service.submit_document(content=b"second version", original_name="same.md")
    )
    await asyncio.sleep(0.05)
    assert not second.done()
    release_insert.set()

    accepted = await first
    with pytest.raises(FileExistsError):
        await second

    rows = await real_postgres_client.fetch_all(
        """
        SELECT document_id, content_hash, status
        FROM public.project_documents
        WHERE project_id = 'project-1' AND relative_path = 'same.md'
          AND deleted_at IS NULL
        """
    )
    assert len(rows) == 1
    assert str(rows[0]["document_id"]) == accepted["document_id"]
    assert rows[0]["content_hash"] == hashlib.sha256(b"first version").hexdigest()
    assert rows[0]["status"] == "indexed"
    assert service._filesystem.read_bytes("same.md") == b"first version"
    reconciled = await service.reconcile_project_files()
    assert reconciled["created"] == 0
    assert reconciled["changed"] == 0
    assert reconciled["deleted"] == 0


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.requires_pgvector
@pytest.mark.no_network
async def test_cancelled_upload_tombstones_postgres_before_removing_source(
    real_postgres_client,
    tmp_path,
    monkeypatch,
):
    service = _document_service(real_postgres_client, tmp_path)
    insert_started = asyncio.Event()
    release_insert = asyncio.Event()
    real_insert = service._writer.insert_document

    async def delayed_insert(**kwargs):
        insert_started.set()
        await release_insert.wait()
        return await real_insert(**kwargs)

    monkeypatch.setattr(service._writer, "insert_document", delayed_insert)
    upload = asyncio.create_task(
        service.submit_document(content=b"cancelled", original_name="cancel.md")
    )
    await asyncio.wait_for(insert_started.wait(), 5)
    upload.cancel()
    release_insert.set()

    with pytest.raises(asyncio.CancelledError):
        await upload

    row = await real_postgres_client.fetch_one(
        """
        SELECT status, deleted_at IS NOT NULL AS deleted
        FROM public.project_documents
        WHERE project_id = 'project-1' AND relative_path = 'cancel.md'
        """
    )
    assert row == {"status": "deleted", "deleted": True}
    assert not service._filesystem.root.joinpath("cancel.md").exists()
    reconciled = await service.reconcile_project_files()
    assert reconciled["created"] == 0


@pytest.mark.storage
@pytest.mark.requires_postgres
@pytest.mark.requires_pgvector
@pytest.mark.no_network
async def test_code_in_a_workspace_is_kept_and_grepped_but_not_indexed(
    real_postgres_client, tmp_path
):
    await real_postgres_client.execute(
        """UPDATE public.projects SET workspaces = '{"api": {"read_only": false}}'::jsonb
           WHERE project_id = 'project-1'"""
    )
    service = _document_service(real_postgres_client, tmp_path)

    code = await service.submit_document(
        content=b"def rotate_api_token():\n    return 'rotated'\n",
        original_name="tokens.py", relative_path="api/tokens.py",
    )
    note = await service.submit_document(
        content=b"How we rotate the api token each quarter.\n",
        original_name="rotation.md", relative_path="api/rotation.md",
    )

    assert code["status"] == "skipped" and note["status"] == "indexed"
    chunks = await real_postgres_client.fetch_all(
        "SELECT document_id FROM public.document_chunks WHERE document_id = %s",
        (code["document_id"],),
    )
    assert chunks == []
    assert service._filesystem.read_bytes("api/tokens.py").startswith(b"def rotate")

    service._filesystem.write_bytes("api/.env", b"rotate_api_token=secret\n")
    service._filesystem.write_bytes(
        "api/node_modules/pkg/index.js", b"rotate_api_token()\n"
    )
    found = await service.grep_project_files("ROTATE_API_TOKEN", path_prefix="api")
    assert [(match["path"], match["line"]) for match in found["matches"]] == [
        ("api/tokens.py", 1)
    ]
    # A match can be cited: the catalog knows the file, by the same hash as
    # the bytes that matched. Files the catalog leaves out are not listed.
    disk_hash = hashlib.sha256(service._filesystem.read_bytes("api/tokens.py")).hexdigest()
    assert found["matches"][0]["content_hash"] == disk_hash
    documents = await service.project_documents_for_paths(
        ["api/tokens.py", "api/node_modules/pkg/index.js", "api/.env"]
    )
    assert list(documents) == ["api/tokens.py"]
    assert documents["api/tokens.py"]["content_hash"] == disk_hash
    assert documents["api/tokens.py"]["document_id"] == code["document_id"]
