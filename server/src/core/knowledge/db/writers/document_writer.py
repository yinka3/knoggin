"""Write queries for the document knowledge base."""

import json
import uuid
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Optional, Union

from common.exceptions import SavedWebLinkAlreadyExistsError
from common.utils.time_utils import parse_iso_time
from infrastructure.postgres_client import PostgresClient

if TYPE_CHECKING:
    from core.knowledge.documents.extraction import DocumentChunk, DocumentParseSnapshot


class DocumentWriter:
    """All INSERT / UPDATE / DELETE queries scoped to a single project."""

    def __init__(self, client: PostgresClient, project_id: str) -> None:
        self._client = client
        self._project_id = project_id

    async def queue_legacy_locator_reindex(
        self,
        *,
        standard_pdf_fingerprint: str,
        ocr_pdf_fingerprint: str,
        notebook_fingerprint: str,
        code_fingerprints: Optional[Dict[str, str]] = None,
    ) -> int:
        """Queue old indexed snapshots while preserving them until replacement.

        ``code_fingerprints`` maps a code extension to the parser identity of
        its current chunking; an indexed file with another identity is queued.
        """
        async with self._client.transaction() as cur:
            await cur.execute(
                """
                UPDATE public.project_documents AS document
                SET status = 'queued', index_attempt_count = 0,
                    next_index_retry_at = NULL, last_index_failure_kind = NULL,
                    error_message = NULL, updated_at = now()
                FROM public.document_parse_snapshots AS snapshot
                WHERE document.project_id = %s
                  AND document.status = 'indexed'
                  AND document.current_snapshot_id = snapshot.snapshot_id
                  AND snapshot.source_content_hash = document.content_hash
                  AND ((document.extension = '.pdf' AND snapshot.parser_fingerprint <>
                        CASE document.extraction_mode
                            WHEN 'ocr' THEN %s
                            ELSE %s
                        END)
                    OR (document.extension = '.ipynb' AND snapshot.parser_fingerprint <> %s)
                    OR snapshot.parser_fingerprint <> COALESCE(
                        %s::jsonb ->> document.extension, snapshot.parser_fingerprint))
                RETURNING document.document_id
                """,
                (
                    self._project_id,
                    ocr_pdf_fingerprint,
                    standard_pdf_fingerprint,
                    notebook_fingerprint,
                    json.dumps(code_fingerprints or {}),
                ),
            )
            return len(await cur.fetchall())

    @staticmethod
    def _validate_chunk_embeddings(
        chunks: List[Union["DocumentChunk", str]],
        embeddings: List[List[float]],
        operation: str,
    ) -> None:
        if len(chunks) != len(embeddings):
            raise ValueError(
                f"{operation}: chunks and embeddings must have the same length"
            )
        for chunk, embedding in zip(chunks, embeddings):
            json.dumps(embedding, allow_nan=False)
            if not isinstance(chunk, str) and chunk.layout_region is not None:
                json.dumps(chunk.layout_region, allow_nan=False)

    @staticmethod
    async def _copy_chunk_rows(cur, rows: List[tuple]) -> None:
        """Load chunk rows with one COPY stream instead of per-row executes."""
        if not rows:
            return
        async with cur.copy(
            """
            COPY public.document_chunks (
                chunk_id,
                document_id,
                snapshot_id,
                chunk_index,
                content,
                relative_path,
                embedding,
                language,
                chunk_kind,
                symbol_name,
                page_number,
                start_line,
                end_line,
                start_row,
                end_row,
                section_path,
                start_paragraph,
                end_paragraph,
                layout_region
            ) FROM STDIN
            """
        ) as copy:
            for row in rows:
                await copy.write_row(row)

    @staticmethod
    def _chunk_copy_row(
        *,
        document_id: str,
        snapshot_id: str,
        relative_path: str,
        chunk_index: int,
        chunk: Union["DocumentChunk", str],
        embedding: List[float],
    ) -> tuple:
        if isinstance(chunk, str):
            from core.knowledge.documents.extraction import DocumentChunk

            chunk = DocumentChunk(content=chunk)
        return (
            str(uuid.uuid4()),
            document_id,
            snapshot_id,
            chunk_index,
            chunk.content,
            relative_path,
            json.dumps(embedding, allow_nan=False),
            chunk.language,
            chunk.chunk_kind,
            chunk.symbol_name,
            chunk.page_number,
            chunk.start_line,
            chunk.end_line,
            chunk.start_row,
            chunk.end_row,
            list(chunk.section_path) if chunk.section_path is not None else None,
            chunk.start_paragraph,
            chunk.end_paragraph,
            json.dumps(chunk.layout_region, allow_nan=False)
            if chunk.layout_region is not None
            else None,
        )

    async def insert_document(
        self,
        *,
        document_id: str,
        original_name: str,
        relative_path: str,
        extension: str,
        size_bytes: int,
        content_hash: str,
        extraction_mode: str,
        extraction_strategy: str,
        created_at: str,
    ) -> None:
        """
        Insert one project-owned document catalog row atomically.
        """
        async with self._client.transaction() as cur:
            await cur.execute(
                """
                INSERT INTO public.project_documents (
                    document_id,
                    project_id,
                    original_name,
                    relative_path,
                    extension,
                    size_bytes,
                    content_hash,
                    extraction_mode,
                    extraction_strategy,
                    scan_managed,
                    status,
                    created_at,
                    updated_at
                )
                VALUES (
                    %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, false, 'queued', %s, %s
                )
                """,
                (
                    document_id,
                    self._project_id,
                    original_name,
                    relative_path,
                    extension,
                    size_bytes,
                    content_hash,
                    extraction_mode,
                    extraction_strategy,
                    created_at,
                    created_at,
                ),
            )

    async def apply_filesystem_reconciliation(
        self,
        *,
        created: List[Dict[str, Any]],
        changed: List[Dict[str, Any]],
        deleted_document_ids: List[str],
        updated_at: str,
        unreadable_document_ids: Iterable[str] = (),
        readable_document_ids: Iterable[str] = (),
    ) -> None:
        """Apply one filesystem/catalog reconciliation as a single transaction.

        A changed path keeps its document identity. Its old immutable parse
        snapshots remain available for provenance, while the current retrieval
        projection is cleared until the new bytes are indexed. Unreadable
        documents are only marked, keeping their status and current index;
        readable ones lose the mark.
        """
        unreadable_document_ids = [str(item) for item in unreadable_document_ids]
        readable_document_ids = [str(item) for item in readable_document_ids]
        affected_document_ids = [
            str(item["document_id"]) for item in changed
        ] + [str(document_id) for document_id in deleted_document_ids]
        async with self._client.transaction() as cur:
            for item in changed:
                await cur.execute(
                    """
                    UPDATE public.project_documents
                    SET original_name = %s,
                        extension = %s,
                        size_bytes = %s,
                        content_hash = %s,
                        current_snapshot_id = NULL,
                        status = 'queued',
                        deleted_at = NULL,
                        indexed_at = NULL,
                        error_message = NULL,
                        index_attempt_count = 0,
                        next_index_retry_at = NULL,
                        last_index_failure_kind = NULL,
                        updated_at = %s
                    WHERE document_id = %s
                      AND project_id = %s
                      AND status <> 'deleted'
                    """,
                    (
                        item["original_name"],
                        item["extension"],
                        item["size_bytes"],
                        item["content_hash"],
                        updated_at,
                        item["document_id"],
                        self._project_id,
                    ),
                )
            for item in created:
                await cur.execute(
                    """
                    INSERT INTO public.project_documents (
                        document_id,
                        project_id,
                        original_name,
                        relative_path,
                        extension,
                        size_bytes,
                        content_hash,
                        scan_managed,
                        status,
                        created_at,
                        updated_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, true, 'queued', %s, %s)
                    """,
                    (
                        item["document_id"],
                        self._project_id,
                        item["original_name"],
                        item["relative_path"],
                        item["extension"],
                        item["size_bytes"],
                        item["content_hash"],
                        updated_at,
                        updated_at,
                    ),
                )
            if deleted_document_ids:
                await cur.execute(
                    """
                    UPDATE public.project_documents
                    SET status = 'deleted',
                        deleted_at = COALESCE(deleted_at, %s),
                        current_snapshot_id = NULL,
                        indexed_at = NULL,
                        error_message = NULL,
                        index_attempt_count = 0,
                        next_index_retry_at = NULL,
                        last_index_failure_kind = NULL,
                        updated_at = %s
                    WHERE project_id = %s
                      AND document_id = ANY(%s)
                      AND status <> 'deleted'
                    """,
                    (
                        updated_at,
                        updated_at,
                        self._project_id,
                        deleted_document_ids,
                    ),
                )
            if unreadable_document_ids:
                await cur.execute(
                    """
                    UPDATE public.project_documents
                    SET unreadable_since = %s
                    WHERE project_id = %s
                      AND document_id = ANY(%s)
                      AND status <> 'deleted'
                      AND unreadable_since IS NULL
                    """,
                    (updated_at, self._project_id, unreadable_document_ids),
                )
            if readable_document_ids:
                await cur.execute(
                    """
                    UPDATE public.project_documents
                    SET unreadable_since = NULL
                    WHERE project_id = %s AND document_id = ANY(%s)
                    """,
                    (self._project_id, readable_document_ids),
                )
            if affected_document_ids:
                await cur.execute(
                    """
                    DELETE FROM public.document_chunks
                    WHERE document_id IN (
                        SELECT document_id FROM public.project_documents
                        WHERE project_id = %s AND document_id = ANY(%s)
                    )
                    """,
                    (self._project_id, affected_document_ids),
                )

    async def apply_workspace_index_rule(
        self, *, extensions: Iterable[str], document_id: str | None = None
    ) -> int:
        """Skip code, config and data inside a workspace; queue a skipped file
        again once it no longer qualifies (its workspace was removed). Returns
        how many were queued again."""
        in_workspace = """split_part(pd.relative_path, '/', 2) <> ''
            AND project.workspaces ? split_part(pd.relative_path, '/', 1)
            AND pd.extension = ANY(%(extensions)s)"""
        scope = "" if document_id is None else "AND pd.document_id = %(document_id)s"
        params = {"project_id": self._project_id, "extensions": sorted(extensions),
                  "document_id": document_id}
        # One transaction: a crash between skipping and requeueing must not
        # leave half the rule applied.
        async with self._client.transaction() as cur:
            await cur.execute(
                # Drop the current snapshot so a skipped file's old chunks stop
                # appearing in search and reads; requeueing reindexes it.
                f"""UPDATE public.project_documents AS pd SET status = 'skipped',
                           current_snapshot_id = NULL,
                           index_attempt_count = 0, next_index_retry_at = NULL,
                           error_message = NULL, updated_at = now()
                    FROM public.projects AS project
                    WHERE project.project_id = pd.project_id AND pd.project_id = %(project_id)s
                      AND pd.status IN ('queued', 'failed', 'indexed') AND {in_workspace} {scope}""",
                params,
            )
            await cur.execute(
                f"""UPDATE public.project_documents AS pd SET status = 'queued', updated_at = now()
                    FROM public.projects AS project
                    WHERE project.project_id = pd.project_id AND pd.project_id = %(project_id)s
                      AND pd.status = 'skipped' AND NOT ({in_workspace}) {scope}""",
                params,
            )
            return cur.rowcount

    async def mark_derived_from_web(self, relative_paths: List[str]) -> None:
        """Flag live documents at these paths as written after web reads.
        The flag never clears: later edits do not remove the quoted text."""
        await self._client.execute(
            """UPDATE public.project_documents SET derived_from_web = true
               WHERE project_id = %s AND relative_path = ANY(%s) AND status <> 'deleted'""",
            (self._project_id, list(relative_paths)),
        )

    async def delete_document(
        self,
        *,
        document_id: str,
    ) -> Optional[Dict]:
        """Tombstone a document while retaining immutable parse evidence."""
        async with self._client.transaction() as cur:
            await cur.execute(
                """
            UPDATE public.project_documents
            SET status = 'deleted',
                deleted_at = COALESCE(deleted_at, now()),
                indexed_at = NULL,
                error_message = NULL,
                index_attempt_count = 0,
                next_index_retry_at = NULL,
                last_index_failure_kind = NULL,
                updated_at = now()
            WHERE document_id = %s
              AND project_id = %s
              AND status <> 'deleted'
            RETURNING
                document_id,
                project_id,
                original_name,
                relative_path,
                extension,
                size_bytes,
                content_hash,
                extraction_mode,
                extraction_strategy,
                current_snapshot_id,
                status,
                index_attempt_count,
                next_index_retry_at,
                last_index_failure_kind,
                created_at,
                updated_at,
                indexed_at,
                error_message,
                deleted_at
                """,
                (document_id, self._project_id),
            )
            row = await cur.fetchone()
            if row is None:
                return None
            await cur.execute(
                """
                DELETE FROM public.document_chunks
                WHERE document_id = %s
                """,
                (document_id,),
            )
            return dict(row)

    async def transition_index_status(
        self,
        *,
        document_id: str,
        status: str,
        allowed_statuses: tuple[str, ...],
        updated_at: str,
        reset_attempts: bool = False,
    ) -> Optional[Dict]:
        """Atomically transition one project-owned document into a work state."""
        allowed = tuple(allowed_statuses)
        async with self._client.transaction() as cur:
            await cur.execute(
                """
                UPDATE public.project_documents
                SET
                    status = %s,
                    indexed_at = CASE
                        WHEN current_snapshot_id IS NULL THEN NULL
                        ELSE indexed_at
                    END,
                    error_message = NULL,
                    index_attempt_count = CASE
                        WHEN %s THEN 0
                        ELSE index_attempt_count
                    END,
                    next_index_retry_at = NULL,
                    last_index_failure_kind = CASE
                        WHEN %s THEN NULL
                        ELSE last_index_failure_kind
                    END,
                    updated_at = %s
                WHERE document_id = %s
                  AND project_id = %s
                  AND status = ANY(%s)
                RETURNING
                    document_id,
                    project_id,
                    original_name,
                    relative_path,
                    extension,
                    size_bytes,
                    content_hash,
                    extraction_mode,
                    extraction_strategy,
                    current_snapshot_id,
                    status,
                    index_attempt_count,
                    next_index_retry_at,
                    last_index_failure_kind,
                    created_at,
                    updated_at,
                    indexed_at,
                    error_message
                """,
                (
                    status,
                    reset_attempts,
                    reset_attempts,
                    updated_at,
                    document_id,
                    self._project_id,
                    list(allowed),
                ),
            )
            row = await cur.fetchone()
            return dict(row) if row else None

    async def requeue_interrupted_indexes(self, *, updated_at: str) -> int:
        """Make work left in ``indexing`` by a stopped process recoverable."""
        rows = await self._client.fetch_all(
            """
            UPDATE public.project_documents
            SET
                status = 'queued',
                next_index_retry_at = NULL,
                updated_at = %s
            WHERE project_id = %s
              AND status = 'indexing'
            RETURNING document_id
            """,
            (updated_at, self._project_id),
        )
        return len(rows)

    async def requeue_index_claims(
        self,
        *,
        document_ids: List[str],
        updated_at: str,
    ) -> int:
        """Release specific cancelled index claims back to the durable queue."""
        if not document_ids:
            return 0
        rows = await self._client.fetch_all(
            """
            UPDATE public.project_documents
            SET
                status = 'queued',
                next_index_retry_at = NULL,
                error_message = NULL,
                updated_at = %s
            WHERE project_id = %s
              AND document_id = ANY(%s)
              AND status = 'indexing'
            RETURNING document_id
            """,
            (updated_at, self._project_id, document_ids),
        )
        return len(rows)

    async def persist_indexed_chunks(
        self,
        *,
        document_id: str,
        chunks: List[Union["DocumentChunk", str]],
        embeddings: List[List[float]],
        parse_snapshot: "DocumentParseSnapshot",
        indexed_at: str,
        read_content_hash: str,
    ) -> Optional[Dict]:
        """Publish one immutable parse snapshot and its current chunk projection.

        The transaction verifies the exact bytes that were parsed, records the
        snapshot first, replaces only the current retrieval projection, and
        moves the document pointer last.  Earlier snapshots remain available to
        existing source references after a reindex or tombstone.
        """
        self._validate_chunk_embeddings(
            chunks,
            embeddings,
            "persist_indexed_chunks",
        )
        snapshot_id = str(uuid.uuid4())
        snapshot_payload = json.dumps(parse_snapshot.to_storage_payload(), allow_nan=False)
        async with self._client.transaction() as cur:
            await cur.execute(
                """
                SELECT
                    document_id,
                    project_id,
                    original_name,
                    relative_path,
                    extension,
                    size_bytes,
                    content_hash,
                    extraction_mode,
                    extraction_strategy,
                    current_snapshot_id,
                    status,
                    index_attempt_count,
                    next_index_retry_at,
                    last_index_failure_kind,
                    created_at,
                    updated_at,
                    indexed_at,
                    error_message,
                    (
                        SELECT COUNT(*)::INTEGER
                        FROM public.document_chunks AS dc
                        WHERE dc.document_id = pd.document_id
                    ) AS chunk_count
                FROM public.project_documents AS pd
                WHERE pd.document_id = %s
                  AND pd.project_id = %s
                FOR UPDATE
                """,
                (document_id, self._project_id),
            )
            locked = await cur.fetchone()
            if locked is None:
                return None
            if locked["content_hash"] != read_content_hash:
                return None
            if locked["status"] == "indexed":
                return dict(locked)
            if locked["status"] != "indexing":
                return None

            await cur.execute(
                """
                INSERT INTO public.document_parse_snapshots (
                    snapshot_id,
                    document_id,
                    source_content_hash,
                    parser_name,
                    parser_version,
                    parser_fingerprint,
                    snapshot
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
                """,
                (
                    snapshot_id,
                    document_id,
                    read_content_hash,
                    parse_snapshot.parser_name,
                    parse_snapshot.parser_version,
                    parse_snapshot.parser_fingerprint,
                    snapshot_payload,
                ),
            )
            await cur.execute(
                """
                DELETE FROM public.document_chunks
                WHERE document_id = %s
                """,
                (document_id,),
            )
            await self._copy_chunk_rows(
                cur,
                [
                    self._chunk_copy_row(
                        document_id=document_id,
                        snapshot_id=snapshot_id,
                        relative_path=locked["relative_path"],
                        chunk_index=chunk_index,
                        chunk=chunk,
                        embedding=embedding,
                    )
                    for chunk_index, (chunk, embedding) in enumerate(
                        zip(chunks, embeddings)
                    )
                ],
            )

            await cur.execute(
                """
                UPDATE public.project_documents
                SET
                    current_snapshot_id = %s,
                    status = 'indexed',
                    indexed_at = %s,
                    error_message = NULL,
                    index_attempt_count = 0,
                    next_index_retry_at = NULL,
                    last_index_failure_kind = NULL,
                    updated_at = %s
                WHERE document_id = %s
                RETURNING
                    document_id,
                    project_id,
                    original_name,
                    relative_path,
                    extension,
                    size_bytes,
                    content_hash,
                    extraction_mode,
                    extraction_strategy,
                    current_snapshot_id,
                    status,
                    index_attempt_count,
                    next_index_retry_at,
                    last_index_failure_kind,
                    created_at,
                    updated_at,
                    indexed_at,
                    error_message
                """,
                (snapshot_id, indexed_at, indexed_at, document_id),
            )
            updated = await cur.fetchone()
            if updated is None:
                raise RuntimeError("Indexed document status update failed")
            result = dict(updated)
            result["chunk_count"] = len(chunks)
            return result

    async def record_index_failure(
        self,
        *,
        document_id: str,
        error_message: str,
        failure_kind: str,
        retryable: bool,
        max_attempts: int,
        retry_backoff_seconds: int,
        updated_at: str,
    ) -> Dict | None:
        """
        Record one classified failure and either schedule a bounded retry or
        leave it failed for explicit user retry. Existing snapshots remain
        queryable because publication never starts until this method succeeds.
        """
        if failure_kind not in {"transient_dependency", "invalid_content"}:
            raise ValueError("failure_kind is not supported")
        if max_attempts < 1 or retry_backoff_seconds < 1:
            raise ValueError("retry policy must be positive")
        now = parse_iso_time(updated_at)
        if now is None:
            raise ValueError("updated_at must be an ISO timestamp")
        async with self._client.transaction() as cur:
            await cur.execute(
                """
                        SELECT status, current_snapshot_id, index_attempt_count
                        FROM public.project_documents
                        WHERE document_id = %s
                          AND project_id = %s
                        FOR UPDATE
                        """,
                (document_id, self._project_id),
            )
            row = await cur.fetchone()
            if row is None or row["status"] != "indexing":
                return None
            attempt_count = int(row["index_attempt_count"]) + 1
            should_retry = retryable and attempt_count < max_attempts
            retry_at = (
                now + timedelta(seconds=retry_backoff_seconds * (2 ** (attempt_count - 1)))
                if should_retry
                else None
            )
            if row["current_snapshot_id"] is None:
                await cur.execute(
                    """
                    DELETE FROM public.document_chunks
                    WHERE document_id = %s
                    """,
                    (document_id,),
                )
            await cur.execute(
                """
                UPDATE public.project_documents
                SET
                    status = CASE WHEN %s THEN 'queued' ELSE 'failed' END,
                    indexed_at = CASE
                        WHEN current_snapshot_id IS NULL THEN NULL
                        ELSE indexed_at
                    END,
                    error_message = %s,
                    index_attempt_count = %s,
                    next_index_retry_at = %s,
                    last_index_failure_kind = %s,
                    updated_at = %s
                WHERE document_id = %s
                  AND project_id = %s
                  AND status = 'indexing'
                RETURNING
                    document_id,
                    project_id,
                    current_snapshot_id,
                    status,
                    index_attempt_count,
                    next_index_retry_at,
                    last_index_failure_kind,
                    error_message
                """,
                (
                    should_retry,
                    error_message,
                    attempt_count,
                    retry_at.isoformat() if retry_at is not None else None,
                    failure_kind,
                    updated_at,
                    document_id,
                    self._project_id,
                ),
            )
            updated = await cur.fetchone()
            return dict(updated) if updated else None

    async def upsert_scan_settings(
        self,
        *,
        settings_json: str,
        saved_at: str,
    ) -> None:
        """Insert or update project scan settings."""
        await self._client.execute(
            """
            INSERT INTO public.project_document_scan_settings (
                project_id,
                settings,
                created_at,
                updated_at
            )
            VALUES (%s, %s::jsonb, %s, %s)
            ON CONFLICT (project_id) DO UPDATE
            SET
                settings = EXCLUDED.settings,
                updated_at = EXCLUDED.updated_at
            """,
            (self._project_id, settings_json, saved_at, saved_at),
        )

    async def delete_scan_settings(self) -> None:
        """Remove saved scan settings for this project."""
        await self._client.execute(
            """
            DELETE FROM public.project_document_scan_settings
            WHERE project_id = %s
            """,
            (self._project_id,),
        )

    async def insert_saved_web_link(
        self,
        *,
        link_id: str,
        url: str,
        title: str | None,
        summary: str | None,
        created_at: str,
        source_ref_id: str | None = None,
    ) -> Dict:
        """Persist one project-owned bookmark without document derivation."""
        async with self._client.transaction() as cur:
            await cur.execute(
                """
                INSERT INTO public.saved_web_links (
                    link_id,
                    project_id,
                    url,
                    title,
                    summary,
                    created_at,
                    updated_at,
                    source_ref_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (project_id, url) DO NOTHING
                RETURNING
                    link_id,
                    project_id,
                    url,
                    title,
                    summary,
                    created_at,
                    updated_at,
                    source_ref_id
                """,
                (
                    link_id,
                    self._project_id,
                    url,
                    title,
                    summary,
                    created_at,
                    created_at,
                    source_ref_id,
                ),
            )
            row = await cur.fetchone()
        if row is None:
            raise SavedWebLinkAlreadyExistsError()
        return dict(row)

    async def update_saved_web_link(
        self,
        *,
        link_id: str,
        title: str | None,
        summary: str | None,
        update_title: bool,
        update_summary: bool,
        updated_at: str,
    ) -> Optional[Dict]:
        """Update supplied bookmark fields without overwriting concurrent edits."""
        async with self._client.transaction() as cur:
            await cur.execute(
                """
                UPDATE public.saved_web_links
                SET
                    title = CASE WHEN %s THEN %s ELSE title END,
                    summary = CASE WHEN %s THEN %s ELSE summary END,
                    updated_at = %s
                WHERE link_id = %s
                  AND project_id = %s
                RETURNING
                    link_id,
                    project_id,
                    url,
                    title,
                    summary,
                    created_at,
                    updated_at,
                    source_ref_id
                """,
                (
                    update_title,
                    title,
                    update_summary,
                    summary,
                    updated_at,
                    link_id,
                    self._project_id,
                ),
            )
            row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def delete_saved_web_link(self, *, link_id: str) -> bool:
        """Remove a project bookmark without touching source provenance."""
        async with self._client.transaction() as cur:
            await cur.execute(
                """
                DELETE FROM public.saved_web_links
                WHERE link_id = %s
                  AND project_id = %s
                RETURNING link_id
                """,
                (link_id, self._project_id),
            )
            return await cur.fetchone() is not None
