"""Read-only queries for the document knowledge base."""

import json
from datetime import datetime
from typing import Dict, Iterable, List, Optional
from uuid import UUID

from common.scoping import require_scope_value, require_visible_project_ids
from infrastructure.postgres_client import PostgresClient


class DocumentReader:
    """Read document content in one active project and its readable projects."""

    def __init__(
        self,
        client: PostgresClient,
        project_id: str,
        readable_project_ids: Optional[Iterable[str]] = None,
    ) -> None:
        self._client = client
        self._project_id = require_scope_value(
            project_id, "project_id", "DocumentReader"
        )
        self._readable_project_ids = require_visible_project_ids(
            readable_project_ids or [self._project_id], "DocumentReader"
        )
        if self._project_id not in self._readable_project_ids:
            raise ValueError("DocumentReader readable_project_ids must include project_id")

    def _document_visibility_sql(self, alias: str = "pd") -> str:
        """Return the readable-project document policy."""
        return f"""
              AND {alias}.project_id = ANY(%s)
        """

    def _document_visibility_params(self) -> tuple:
        return (self._readable_project_ids,)

    @staticmethod
    def _escape_like(value: str) -> str:
        return (
            value.replace("\\", "\\\\")
            .replace("%", "\\%")
            .replace("_", "\\_")
        )

    async def index_statuses(self, document_ids: list[str]) -> List[Dict]:
        """Each of these documents' path, index status, next retry and error."""

        return await self._client.fetch_all(
            """SELECT document_id::text AS document_id, relative_path, status,
                      next_index_retry_at, error_message
               FROM public.project_documents
               WHERE project_id = %s AND document_id = ANY(%s::uuid[])""",
            (self._project_id, document_ids),
        )

    async def document_id_for_path(self, relative_path: str) -> Optional[str]:
        """The id of the project document at this path, unless deleted."""

        row = await self._client.fetch_one(
            """SELECT document_id::text AS document_id FROM public.project_documents
                   WHERE project_id = %s AND relative_path = %s AND status <> 'deleted'""",
            (self._project_id, relative_path),
        )
        return None if row is None else row["document_id"]

    async def fetch_scan_settings(self) -> Optional[Dict]:
        """Return the raw settings row for this project, or None."""
        rows = await self._client.fetch_all(
            """
            SELECT settings
            FROM public.project_document_scan_settings
            WHERE project_id = %s
            """,
            (self._project_id,),
        )
        return rows[0] if rows else None

    async def list_saved_web_links(
        self, *, limit: int, before: tuple[datetime, UUID] | None = None
    ) -> List[Dict]:
        """List project bookmarks in newest-first cursor order."""
        cursor_sql = "AND (updated_at, link_id) < (%s, %s)" if before else ""
        params = [self._project_id]
        if before:
            params.extend(before)
        params.append(limit)
        return await self._client.fetch_all(
            f"""
            SELECT
                link_id,
                project_id,
                url,
                title,
                summary,
                created_at,
                updated_at,
                source_ref_id
            FROM public.saved_web_links
            WHERE project_id = %s
            {cursor_sql}
            ORDER BY updated_at DESC, link_id DESC
            LIMIT %s
            """,
            tuple(params),
        )

    async def fetch_saved_web_link(self, *, link_id: str) -> Optional[Dict]:
        """Return one bookmark only when it belongs to the active project."""
        rows = await self._client.fetch_all(
            """
            SELECT
                link_id,
                project_id,
                url,
                title,
                summary,
                created_at,
                updated_at,
                source_ref_id
            FROM public.saved_web_links
            WHERE link_id = %s
              AND project_id = %s
            """,
            (link_id, self._project_id),
        )
        return rows[0] if rows else None

    async def fetch_documents_by_reference(
        self,
        *,
        document_id: Optional[str],
        relative_path: Optional[str],
    ) -> List[Dict]:
        """
        Return up to 2 visible document rows matching either document_id or
        relative_path. Exactly one of the two selectors must be provided.
        """
        if (document_id is None) == (relative_path is None):
            raise ValueError(
                "provide exactly one of document_id or relative_path"
            )
        selector = (
            "pd.document_id = %s"
            if document_id is not None
            else "pd.relative_path = %s"
        )
        selector_value = (
            document_id if document_id is not None else relative_path
        )
        return await self._client.fetch_all(
            """
            SELECT
                pd.document_id,
                pd.project_id,
                pd.original_name,
                pd.relative_path,
                pd.extension,
                pd.size_bytes,
                pd.content_hash,
                pd.extraction_mode,
                pd.extraction_strategy,
                pd.current_snapshot_id,
                pd.status,
                pd.index_attempt_count,
                pd.next_index_retry_at,
                pd.last_index_failure_kind,
                pd.created_at,
                pd.updated_at,
                pd.indexed_at,
                pd.error_message,
                pd.unreadable_since,
                (
                    SELECT COUNT(*)::INTEGER
                    FROM public.document_chunks AS dc
                    WHERE dc.document_id = pd.document_id
                      AND dc.snapshot_id = pd.current_snapshot_id
                ) AS chunk_count
            FROM public.project_documents AS pd
            WHERE """
            + selector
            + """
              AND pd.status <> 'deleted'
            """
            + self._document_visibility_sql()
            + """
            ORDER BY pd.created_at DESC, pd.document_id DESC
            LIMIT 2
            """,
            (selector_value, *self._document_visibility_params()),
        )

    async def fetch_project_documents_for_paths(
        self,
        *,
        relative_paths: Iterable[str],
    ) -> List[Dict]:
        """Return live active-project rows for an exact bounded path set."""
        paths = list(dict.fromkeys(relative_paths))
        if not paths:
            return []
        return await self._client.fetch_all(
            """
            SELECT
                pd.document_id,
                pd.project_id,
                pd.original_name,
                pd.relative_path,
                pd.extension,
                pd.size_bytes,
                pd.content_hash,
                pd.extraction_mode,
                pd.extraction_strategy,
                pd.scan_managed,
                pd.current_snapshot_id,
                pd.status,
                pd.created_at,
                pd.updated_at,
                pd.indexed_at,
                pd.error_message
            FROM public.project_documents AS pd
            WHERE pd.project_id = %s
              AND pd.relative_path = ANY(%s)
              AND pd.status <> 'deleted'
            ORDER BY pd.relative_path ASC
            """,
            (self._project_id, paths),
        )

    async def fetch_current_parse_snapshot(
        self,
        *,
        document_id: str,
        content_hash: str,
    ) -> Optional[Dict]:
        """Return the current immutable snapshot for a visible source hash."""
        rows = await self._client.fetch_all(
            """
            SELECT
                snapshot.snapshot_id,
                snapshot.document_id,
                snapshot.source_content_hash,
                snapshot.parser_name,
                snapshot.parser_version,
                snapshot.parser_fingerprint,
                snapshot.snapshot,
                snapshot.created_at
            FROM public.document_parse_snapshots AS snapshot
            JOIN public.project_documents AS pd
                ON pd.document_id = snapshot.document_id
            WHERE snapshot.document_id = %s
              AND pd.content_hash = %s
              AND snapshot.source_content_hash = pd.content_hash
              AND snapshot.snapshot_id = pd.current_snapshot_id
              AND pd.status <> 'deleted'
            """
            + self._document_visibility_sql()
            + """
            """,
            (document_id, content_hash, *self._document_visibility_params()),
        )
        return self._normalize_snapshot(rows[0]) if rows else None

    async def fetch_parse_snapshot(
        self,
        *,
        document_id: str,
        snapshot_id: str,
    ) -> Optional[Dict]:
        """Read a retained snapshot, including one from a tombstoned document."""
        rows = await self._client.fetch_all(
            """
            SELECT
                snapshot.snapshot_id,
                snapshot.document_id,
                snapshot.source_content_hash,
                snapshot.parser_name,
                snapshot.parser_version,
                snapshot.parser_fingerprint,
                snapshot.snapshot,
                snapshot.created_at,
                pd.project_id,
                pd.status AS document_status,
                pd.current_snapshot_id
            FROM public.document_parse_snapshots AS snapshot
            JOIN public.project_documents AS pd
                ON pd.document_id = snapshot.document_id
            WHERE snapshot.document_id = %s
              AND snapshot.snapshot_id = %s
            """
            + self._document_visibility_sql()
            + """
            """,
            (document_id, snapshot_id, *self._document_visibility_params()),
        )
        return self._normalize_snapshot(rows[0]) if rows else None

    @staticmethod
    def _normalize_snapshot(row: Dict) -> Dict:
        snapshot = dict(row)
        for key in ("snapshot_id", "document_id", "current_snapshot_id"):
            if snapshot.get(key) is not None:
                snapshot[key] = str(snapshot[key])
        payload = snapshot.get("snapshot")
        if isinstance(payload, str):
            snapshot["snapshot"] = json.loads(payload)
        return snapshot

    async def list_documents_for_index_recovery(
        self,
        *,
        due_at: str,
        limit: int = 16,
    ) -> List[Dict]:
        """Return immediately due initial and retryable document work."""
        return await self._client.fetch_all(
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
                0::INTEGER AS chunk_count
            FROM public.project_documents
            WHERE project_id = %s
              AND (
                (status = 'queued' AND (
                    next_index_retry_at IS NULL OR next_index_retry_at <= %s
                ))
                OR (status = 'failed' AND next_index_retry_at <= %s)
              )
            ORDER BY COALESCE(next_index_retry_at, created_at) ASC, document_id ASC
            LIMIT %s
            """,
            (self._project_id, due_at, due_at, limit),
        )

    async def list_documents_for_reconciliation(
        self,
        *,
        limit: int,
    ) -> List[Dict]:
        """Return this project's active catalog in path order."""
        return await self._client.fetch_all(
            """
            SELECT
                pd.document_id,
                pd.project_id,
                pd.original_name,
                pd.relative_path,
                pd.extension,
                pd.size_bytes,
                pd.content_hash,
                pd.extraction_mode,
                pd.extraction_strategy,
                pd.scan_managed,
                pd.current_snapshot_id,
                pd.status,
                pd.index_attempt_count,
                pd.next_index_retry_at,
                pd.last_index_failure_kind,
                pd.created_at,
                pd.updated_at,
                pd.indexed_at,
                pd.error_message,
                pd.unreadable_since,
                0::INTEGER AS chunk_count
            FROM public.project_documents AS pd
            WHERE pd.project_id = %s
              AND pd.status <> 'deleted'
            ORDER BY pd.relative_path ASC, pd.document_id ASC
            LIMIT %s
            """,
            (self._project_id, limit),
        )

    async def count_documents_for_index_recovery(self) -> int:
        rows = await self._client.fetch_all(
            """
            SELECT COUNT(*)::INTEGER AS count
            FROM public.project_documents
            WHERE project_id = %s
              AND (
                status = 'queued'
                OR (status = 'failed' AND next_index_retry_at IS NOT NULL)
              )
            """,
            (self._project_id,),
        )
        return int(rows[0]["count"]) if rows else 0

    async def count_terminal_index_failures(self) -> int:
        """Count failed project documents that have no automatic retry."""
        rows = await self._client.fetch_all(
            """
            SELECT COUNT(*)::INTEGER AS count
            FROM public.project_documents
            WHERE project_id = %s
              AND status = 'failed'
              AND next_index_retry_at IS NULL
            """,
            (self._project_id,),
        )
        return int(rows[0]["count"]) if rows else 0

    async def next_index_retry_at(self) -> str | None:
        """Return the next delayed retry for this project, if one exists."""
        rows = await self._client.fetch_all(
            """
            SELECT MIN(next_index_retry_at) AS next_index_retry_at
            FROM public.project_documents
            WHERE project_id = %s
              AND next_index_retry_at IS NOT NULL
              AND status IN ('queued', 'failed')
            """,
            (self._project_id,),
        )
        value = rows[0].get("next_index_retry_at") if rows else None
        return value.isoformat() if hasattr(value, "isoformat") else value

    async def list_documents(
        self,
        *,
        path_prefix: Optional[str] = None,
        limit: int = 50,
        before: tuple[datetime, UUID] | None = None,
    ) -> List[Dict]:
        """Paginated list of documents visible to this project."""
        query = """
            SELECT
                pd.document_id,
                pd.project_id,
                pd.original_name,
                pd.relative_path,
                pd.extension,
                pd.size_bytes,
                pd.content_hash,
                pd.extraction_mode,
                pd.extraction_strategy,
                pd.current_snapshot_id,
                pd.status,
                pd.index_attempt_count,
                pd.next_index_retry_at,
                pd.last_index_failure_kind,
                pd.created_at,
                pd.updated_at,
                pd.indexed_at,
                pd.error_message,
                pd.unreadable_since,
                COUNT(dc.chunk_id)::INTEGER AS chunk_count
            FROM public.project_documents AS pd
            LEFT JOIN public.document_chunks AS dc
                ON dc.document_id = pd.document_id
               AND dc.snapshot_id = pd.current_snapshot_id
            WHERE pd.status <> 'deleted'
        """
        params: list = list(self._document_visibility_params())
        query += self._document_visibility_sql()
        if path_prefix is not None:
            escaped = self._escape_like(path_prefix)
            query += (
                " AND (pd.relative_path = %s "
                "OR pd.relative_path LIKE %s ESCAPE '\\')"
            )
            params.extend([path_prefix, f"{escaped}/%"])
        if before is not None:
            query += " AND (pd.created_at, pd.document_id) < (%s, %s)"
            params.extend(before)
        query += """
            GROUP BY pd.document_id
            ORDER BY pd.created_at DESC, pd.document_id DESC
            LIMIT %s
        """
        params.append(limit)
        return await self._client.fetch_all(query, tuple(params))

    async def list_documents_awaiting_index(
        self, *, path_prefix: Optional[str] = None, limit: int = 5
    ) -> List[str]:
        """Paths of visible documents queued or indexing, so search can say
        they are missing from its results for now."""
        query = """
            SELECT pd.relative_path FROM public.project_documents AS pd
            WHERE pd.status IN ('queued', 'indexing')
        """
        params: list = list(self._document_visibility_params())
        query += self._document_visibility_sql()
        if path_prefix is not None:
            escaped = self._escape_like(path_prefix)
            query += (
                " AND (pd.relative_path = %s "
                "OR pd.relative_path LIKE %s ESCAPE '\\')"
            )
            params.extend([path_prefix, f"{escaped}/%"])
        query += " ORDER BY pd.updated_at DESC LIMIT %s"
        params.append(limit)
        return [row["relative_path"] for row in await self._client.fetch_all(query, tuple(params))]

    async def find_indexed_documents_by_name(
        self,
        *,
        document_name: str,
        path_prefix: Optional[str] = None,
    ) -> List[Dict]:
        """Find up to two visible matches across the full indexed catalog."""
        query = """
            SELECT pd.document_id, pd.project_id, pd.original_name,
                   pd.relative_path, pd.status
            FROM public.project_documents AS pd
            WHERE pd.status = 'indexed'
              AND (LOWER(pd.relative_path) = LOWER(%s)
                   OR LOWER(pd.original_name) = LOWER(%s))
        """
        params: list = [document_name, document_name]
        query += self._document_visibility_sql()
        params.extend(self._document_visibility_params())
        if path_prefix is not None:
            escaped = self._escape_like(path_prefix)
            query += (
                " AND (pd.relative_path = %s "
                "OR pd.relative_path LIKE %s ESCAPE '\\')"
            )
            params.extend([path_prefix, f"{escaped}/%"])
        query += """
            ORDER BY CASE WHEN LOWER(pd.relative_path) = LOWER(%s)
                          THEN 0 ELSE 1 END,
                     pd.created_at DESC, pd.document_id DESC
            LIMIT 2
        """
        params.append(document_name)
        return await self._client.fetch_all(query, tuple(params))

    async def search_chunks(
        self,
        *,
        query_text: str,
        query_embedding: List[float],
        n_results: int,
        candidate_limit: int,
        document_filter: Optional[str] = None,
        relative_path: Optional[str] = None,
        path_prefix: Optional[str] = None,
    ) -> List[Dict]:
        """
        Return the top-N chunks from semantic and lexical candidates, fused
        with reciprocal-rank fusion. This keeps conceptual queries useful
        while allowing exact code identifiers and paths to surface.
        """
        embedding_json = json.dumps(query_embedding)
        sql = """
            WITH search_query AS (
                SELECT websearch_to_tsquery('simple', %s) AS terms
            ),
            query_vector AS (
                SELECT %s::vector AS embedding
            ),
            visible_chunks AS NOT MATERIALIZED (
                SELECT
                    dc.chunk_id,
                    dc.document_id,
                    pd.project_id,
                    pd.original_name,
                    pd.relative_path,
                    pd.extension,
                    pd.content_hash,
                    dc.snapshot_id,
                    dc.chunk_index,
                    dc.content,
                    dc.language,
                    dc.chunk_kind,
                    dc.symbol_name,
                    dc.page_number,
                    dc.start_line,
                    dc.end_line,
                    dc.start_row,
                    dc.end_row,
                    dc.section_path,
                    dc.start_paragraph,
                    dc.end_paragraph,
                    dc.layout_region,
                    dc.embedding,
                    dc.search_vector
                FROM public.document_chunks AS dc
                JOIN public.project_documents AS pd
                    ON pd.document_id = dc.document_id
                WHERE pd.status <> 'deleted'
                  AND pd.current_snapshot_id IS NOT NULL
                  AND dc.snapshot_id = pd.current_snapshot_id
        """
        params: list = [query_text, embedding_json]
        sql += self._document_visibility_sql()
        params.extend(self._document_visibility_params())
        if document_filter is not None:
            sql += " AND pd.document_id = %s"
            params.append(document_filter)
        if relative_path is not None:
            sql += " AND pd.relative_path = %s"
            params.append(relative_path)
        if path_prefix is not None:
            escaped = self._escape_like(path_prefix)
            sql += (
                " AND (pd.relative_path = %s "
                "OR pd.relative_path LIKE %s ESCAPE '\\')"
            )
            params.extend([path_prefix, f"{escaped}/%"])
        sql += """
            ),
            semantic_candidates AS (
                SELECT
                    ranked.chunk_id,
                    row_number() OVER (
                        ORDER BY ranked.distance, ranked.chunk_id
                    ) AS semantic_rank
                FROM (
                    SELECT
                        vc.chunk_id,
                        vc.embedding <=> qv.embedding AS distance
                    FROM visible_chunks AS vc
                    CROSS JOIN query_vector AS qv
                    ORDER BY vc.embedding <=> qv.embedding, vc.chunk_id
                    LIMIT %s
                ) AS ranked
            ),
            lexical_candidates AS (
                SELECT
                    ranked.chunk_id,
                    row_number() OVER (
                        ORDER BY ranked.lexical_score DESC, ranked.chunk_id
                    ) AS lexical_rank
                FROM (
                    SELECT
                        vc.chunk_id,
                        ts_rank_cd(vc.search_vector, sq.terms) AS lexical_score
                    FROM visible_chunks AS vc
                    CROSS JOIN search_query AS sq
                    WHERE vc.search_vector @@ sq.terms
                    ORDER BY lexical_score DESC, vc.chunk_id
                    LIMIT %s
                ) AS ranked
            ),
            candidate_ids AS (
                SELECT chunk_id FROM semantic_candidates
                UNION
                SELECT chunk_id FROM lexical_candidates
            )
            SELECT
                vc.document_id,
                vc.project_id,
                vc.original_name,
                vc.relative_path,
                vc.extension,
                vc.content_hash,
                vc.snapshot_id,
                vc.chunk_index,
                vc.content,
                vc.language,
                vc.chunk_kind,
                vc.symbol_name,
                vc.page_number,
                vc.start_line,
                vc.end_line,
                vc.start_row,
                vc.end_row,
                vc.section_path,
                vc.start_paragraph,
                vc.end_paragraph,
                vc.layout_region,
                1 - (vc.embedding <=> qv.embedding) AS score
            FROM candidate_ids AS ci
            JOIN visible_chunks AS vc ON vc.chunk_id = ci.chunk_id
            CROSS JOIN query_vector AS qv
            LEFT JOIN semantic_candidates AS sc ON sc.chunk_id = ci.chunk_id
            LEFT JOIN lexical_candidates AS lc ON lc.chunk_id = ci.chunk_id
            ORDER BY
                COALESCE(1.0 / (60 + sc.semantic_rank), 0)
                + COALESCE(1.0 / (60 + lc.lexical_rank), 0) DESC,
                vc.document_id,
                vc.chunk_index
            LIMIT %s
        """
        params.extend([candidate_limit, candidate_limit, n_results])
        return await self._client.fetch_all(sql, tuple(params))
