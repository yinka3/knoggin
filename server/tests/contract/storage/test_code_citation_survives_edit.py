"""A citation keeps a path and a quote; it must find its passage after an edit.

Line numbers break when lines are inserted above a passage, so a citation
re-finds code by its quote. This indexes a real fixture with the local models,
takes a quote from the chunk a question finds, edits the file (30 lines
inserted above the passage, a nearby method renamed), indexes it again, and
checks the quote, the search and the change check together.
"""

import hashlib
from pathlib import Path

import pytest

from core.knowledge.db.embedding_rebuilder import EmbeddingRebuilder
from core.knowledge.documents import DocumentService, ProjectFilesystemFactory
from tests.unit.core.knowledge.test_retrieval_embedding_smoke import (
    load_local_embedding_service,
)

FIXTURE = (
    Path(__file__).resolve().parents[4]
    / "doc_testing" / "code_fixtures" / "DocumentIndexerRealistic.ts"
)
QUERY = "How does the indexer recover documents left in the indexing state after a restart?"
PASSAGE = "async recoverPendingIndexes()"


def _rank(rows) -> int | None:
    return next(
        (rank for rank, row in enumerate(rows, start=1) if PASSAGE in row["content"]), None
    )


@pytest.mark.slow
@pytest.mark.model
@pytest.mark.requires_postgres
@pytest.mark.requires_pgvector
@pytest.mark.no_network
async def test_a_quoted_passage_is_found_again_after_its_file_is_edited(
    real_postgres_client, tmp_path
):
    embedding = await load_local_embedding_service()
    try:
        await EmbeddingRebuilder(real_postgres_client, embedding).ensure_configuration()
        service = DocumentService(
            project_id="project-1",
            postgres_client=real_postgres_client,
            embedding_service=embedding,
            readable_project_ids=["project-1"],
            filesystem_factory=ProjectFilesystemFactory(tmp_path / "projects"),
            document_rerank_enabled=True,
        )
        source = FIXTURE.read_text(encoding="utf-8")
        document = await service.submit_document(
            content=source.encode(), original_name=FIXTURE.name
        )
        assert document["status"] == "indexed"
        rows = await service.search(QUERY, n_results=5, relative_path=FIXTURE.name)
        rank = _rank(rows)
        assert rank is not None and rank <= 3
        lines = rows[rank - 1]["content"].splitlines()
        start = next(i for i, line in enumerate(lines) if PASSAGE in line)
        quote = "\n".join(lines[start:start + 2]).strip()
        renamed = next(line for line in source.splitlines() if "drainPendingIndexes" in line)

        anchor = source.rfind("\n", 0, source.index(PASSAGE)) + 1
        inserted = "".join(f"// Note {n} added after the passage was cited.\n" for n in range(30))
        edited = (source[:anchor] + inserted + source[anchor:]).replace(
            "drainPendingIndexes", "drainQueuedIndexes"
        )
        await service.update_project_file(
            FIXTURE.name, edited,
            expected_content_hash=hashlib.sha256(source.encode()).hexdigest(),
        )
        current = (await service.project_documents_for_paths([FIXTURE.name]))[FIXTURE.name]
        if current["status"] != "indexed":
            current = await service.index_document(document_id=current["document_id"])

        assert current["status"] == "indexed"
        # The change check: a citation saved before the edit sees a new hash.
        assert current["content_hash"] != document["content_hash"]
        # The quote still finds its passage; the renamed line no longer matches.
        assert await service.excerpt_still_present(
            document_id=current["document_id"], excerpt=quote
        ) is True
        assert await service.excerpt_still_present(
            document_id=current["document_id"], excerpt=renamed.strip()
        ) is False
        # Search still finds it, and its chunk's lines moved with the edit.
        rows = await service.search(QUERY, n_results=5, relative_path=FIXTURE.name)
        # The method keeps its own chunk, named for it, at its new lines.
        rank = _rank(rows)
        assert rank is not None and rank <= 3
        hit = rows[rank - 1]
        line = edited[: edited.index(PASSAGE)].count("\n") + 1
        assert hit["start_line"] <= line <= hit["end_line"]
        assert hit["symbol_name"] == "DocumentIndexerRealistic.recoverPendingIndexes"
    finally:
        embedding.cleanup()
