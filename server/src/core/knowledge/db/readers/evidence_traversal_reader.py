"""Bounded PostgreSQL reads for Context and relationship evidence paths."""

from __future__ import annotations

from typing import Any, Literal
from uuid import UUID

from common.scoping import require_scope_value, require_visible_project_ids


class EvidenceTraversalReader:
    """Read project-owned provenance rows without owning evidence mutations."""

    def __init__(self, client) -> None:
        self.client = client

    async def get_relationship_rows(
        self,
        observation_ids: list[int],
        *,
        user_name: str,
        project_id: str,
        row_limit: int,
    ) -> list[dict[str, Any]]:
        user_name, project_id = self._scope(user_name, project_id)
        return await self._relationship_rows(
            observation_ids,
            user_name=user_name,
            project_scope=project_id,
            project_predicate="observation.project_id = %s",
            row_limit=row_limit,
        )

    async def get_visible_relationship_rows(
        self,
        observation_ids: list[int],
        *,
        user_name: str,
        visible_project_ids: list[str],
        row_limit: int,
    ) -> list[dict[str, Any]]:
        """Read one observation only when it belongs to the visible project set."""

        user_name = require_scope_value(
            user_name,
            "user_name",
            "read_visible_evidence_traversal",
        )
        visible_project_ids = require_visible_project_ids(
            visible_project_ids,
            "read_visible_evidence_traversal",
        )
        return await self._relationship_rows(
            observation_ids,
            user_name=user_name,
            project_scope=visible_project_ids,
            project_predicate="observation.project_id = ANY(%s)",
            row_limit=row_limit,
        )

    async def _relationship_rows(
        self,
        observation_ids: list[int],
        *,
        user_name: str,
        project_scope: str | list[str],
        project_predicate: Literal[
            "observation.project_id = %s",
            "observation.project_id = ANY(%s)",
        ],
        row_limit: int,
    ) -> list[dict[str, Any]]:
        ids = self._positive_ids(observation_ids)
        row_limit = self._row_limit(row_limit)
        if not ids:
            return []
        return await self.client.fetch_all(
            f"""
            SELECT
                observation.observation_id,
                observation.observed_relationship_label,
                observation.observed_at_ms,
                observation.retired_at,
                NULL::uuid AS block_id,
                NULL::text AS block_content_hash,
                NULL::text AS block_markdown,
                NULL::text AS support_kind,
                message.message_id,
                message.role AS message_role,
                message.timestamp_ms AS message_timestamp_ms,
                NULL::uuid AS source_ref_id,
                NULL::text AS source_kind,
                NULL::text AS source_content_hash,
                NULL::jsonb AS source_locator,
                NULL::text AS source_excerpt
            FROM public.relationship_observations AS observation
            JOIN public.projects AS project
              ON project.project_id = observation.project_id
             AND project.user_name = observation.user_name
            -- The row limit applies per observation: a shared LIMIT let a few
            -- message-heavy observations crowd the rest of a batch out, and
            -- those came back as "missing" evidence.
            CROSS JOIN LATERAL (
                SELECT message.message_id, message.role, message.timestamp_ms
                FROM public.relationship_observation_messages AS support
                JOIN public.messages AS message
                  ON message.message_id = support.message_id
                WHERE support.observation_id = observation.observation_id
                  AND support.project_id = observation.project_id
                  -- A forgotten message is no longer evidence, as in the
                  -- support counts; an observation left with none reads
                  -- as missing.
                  AND message.lifecycle_state <> 'forgotten'
                ORDER BY message.message_id
                LIMIT %s
            ) AS message
            WHERE observation.user_name = %s
              AND {project_predicate}
              AND observation.observation_id = ANY(%s)
            ORDER BY observation.observation_id, message.message_id
            """,
            (row_limit, user_name, project_scope, ids),
        )

    async def get_message_rows(
        self,
        message_ids: list[int],
        *,
        user_name: str,
        project_id: str,
        row_limit: int,
    ) -> list[dict[str, Any]]:
        user_name, project_id = self._scope(user_name, project_id)
        ids = self._positive_ids(message_ids)
        row_limit = self._row_limit(row_limit)
        if not ids:
            return []
        return await self.client.fetch_all(
            """
            SELECT
                NULL::bigint AS observation_id,
                NULL::uuid AS block_id,
                message.message_id,
                message.role AS message_role,
                message.timestamp_ms AS message_timestamp_ms,
                NULL::uuid AS source_ref_id
            FROM public.messages AS message
            JOIN public.projects AS project
              ON project.project_id = message.project_id
            WHERE project.user_name = %s
              AND message.project_id = %s
              AND message.message_id = ANY(%s)
              AND message.lifecycle_state <> 'forgotten'
            ORDER BY message.message_id
            LIMIT %s
            """,
            (user_name, project_id, ids, row_limit),
        )

    async def get_context_block_rows(
        self,
        block_ids: list[UUID | str],
        *,
        user_name: str,
        project_id: str,
        row_limit: int,
    ) -> list[dict[str, Any]]:
        user_name, project_id = self._scope(user_name, project_id)
        ids = self._block_ids(block_ids)
        row_limit = self._row_limit(row_limit)
        if not ids:
            return []
        return await self.client.fetch_all(
            """
            SELECT
                NULL::bigint AS observation_id,
                NULL::text AS observed_relationship_label,
                NULL::bigint AS observed_at_ms,
                NULL::timestamptz AS retired_at,
                block.block_id,
                block.content_hash AS block_content_hash,
                block.markdown AS block_markdown,
                support.support_kind,
                support.message_id,
                message.role AS message_role,
                message.timestamp_ms AS message_timestamp_ms,
                support.source_ref_id,
                source.source_kind,
                source.content_hash AS source_content_hash,
                source.locator AS source_locator,
                source.excerpt AS source_excerpt,
                written.revision_id AS written_revision_id,
                written.revision_number AS written_revision_number,
                (extract(epoch FROM written.created_at) * 1000)::bigint AS written_at_ms
            FROM public.project_context_blocks AS block
            JOIN public.projects AS project
              ON project.project_id = block.project_id
            LEFT JOIN public.project_context_block_supports AS support
              ON support.block_id = block.block_id
             AND support.project_id = block.project_id
             -- Neither a forgotten message nor a source it owns is evidence.
             AND NOT EXISTS (
                 SELECT 1
                 FROM public.messages AS forgotten
                 WHERE forgotten.message_id = support.message_id
                   AND forgotten.project_id = support.project_id
                   AND forgotten.lifecycle_state = 'forgotten'
             )
            LEFT JOIN public.messages AS message
              ON message.message_id = support.message_id
             AND message.session_id = support.session_id
             AND message.project_id = support.project_id
            LEFT JOIN public.message_source_refs AS source
              ON source.source_ref_id = support.source_ref_id
             AND source.message_id = support.message_id
             AND source.session_id = support.session_id
             AND source.project_id = support.project_id
            -- A hand-written block: the human edit that first included it.
            LEFT JOIN LATERAL (
                SELECT revision.revision_id, revision.revision_number,
                       revision.created_at
                FROM public.project_context_revision_blocks AS member
                JOIN public.project_context_revisions AS revision
                  ON revision.revision_id = member.revision_id
                 AND revision.project_id = member.project_id
                WHERE member.block_id = block.block_id
                  AND member.project_id = block.project_id
                  AND block.assertion_kind = 'human_asserted'
                  AND revision.origin = 'human_edit'
                ORDER BY revision.revision_number ASC
                LIMIT 1
            ) AS written ON true
            WHERE project.user_name = %s
              AND block.project_id = %s
              AND block.block_id = ANY(%s)
            ORDER BY block.block_id, support.support_kind, support.message_id,
                     support.source_ref_id
            LIMIT %s
            """,
            (user_name, project_id, ids, row_limit),
        )

    @staticmethod
    def _scope(user_name: str, project_id: str) -> tuple[str, str]:
        return (
            require_scope_value(user_name, "user_name", "read_evidence_traversal"),
            require_scope_value(project_id, "project_id", "read_evidence_traversal"),
        )

    @staticmethod
    def _positive_ids(values: list[int]) -> list[int]:
        if len(values) > 128:
            raise ValueError("evidence traversal accepts at most 128 IDs")
        if any(
            not isinstance(value, int) or isinstance(value, bool) or value <= 0
            for value in values
        ):
            raise ValueError("evidence IDs must be positive integers")
        return sorted(set(values))

    @staticmethod
    def _block_ids(values: list[UUID | str]) -> list[UUID]:
        if len(values) > 256:
            raise ValueError("evidence traversal accepts at most 256 Context blocks")
        try:
            return sorted({UUID(str(value)) for value in values}, key=str)
        except (TypeError, ValueError, AttributeError) as exc:
            raise ValueError("evidence Context block IDs must be UUIDs") from exc

    @staticmethod
    def _row_limit(value: int) -> int:
        if not isinstance(value, int) or isinstance(value, bool) or not 1 <= value <= 1_025:
            raise ValueError("evidence row_limit must be between 1 and 1025")
        return value
