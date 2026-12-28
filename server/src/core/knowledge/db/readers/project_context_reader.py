"""Owned reads for canonical project Context revisions and snapshots."""

from __future__ import annotations

from uuid import UUID

from loguru import logger

from common.exceptions import StorageReadError
from common.schema.context import (
    ContextBlockRecord,
    ContextBlockSupportRecord,
    ContextProjectionState,
    ContextRevisionRecord,
    ContextSnapshot,
)
from common.scoping import require_scope_value
from core.knowledge.context.models import ContextMaintenanceState
from core.knowledge.db.context_history_sql import (
    FORGOTTEN_CONTEXT_BLOCKS_SQL,
    forgotten_blocks_params,
)
from infrastructure.postgres_client import PostgresClient

_REVISION_CHANGES = {
    "context_user_note": "user_note",
    "context_forget": "forget",
    "context_file_import": "file_edit",
    "context_restore": "restore",
}


class ProjectContextReader:
    """Read immutable Context materializations through project ownership."""

    def __init__(self, client: PostgresClient) -> None:
        self.client = client

    @staticmethod
    def _raise_storage_read(operation: str, exc: Exception) -> None:
        logger.error("Storage read failed for {}: {}", operation, exc)
        raise StorageReadError(
            operation,
            details={"error_type": type(exc).__name__},
        ) from exc

    async def _fetch_one(
        self,
        operation: str,
        query: str,
        params: tuple[object, ...],
    ) -> dict | None:
        try:
            return await self.client.fetch_one(query, params)
        except Exception as exc:
            self._raise_storage_read(operation, exc)

    async def _fetch_all(
        self,
        operation: str,
        query: str,
        params: tuple[object, ...] | dict[str, object],
    ) -> list[dict]:
        try:
            return await self.client.fetch_all(query, params)
        except Exception as exc:
            self._raise_storage_read(operation, exc)

    async def get_current_revision(
        self,
        *,
        user_name: str,
        project_id: str,
    ) -> ContextRevisionRecord | None:
        """Return the current revision metadata, if Context has been initialized."""

        user_name, project_id = self._scope(user_name, project_id, "get_current_revision")
        row = await self._fetch_one(
            "get_current_revision",
            """
            SELECT
                revision.revision_id,
                revision.project_id,
                revision.revision_number,
                revision.parent_revision_id,
                revision.window_id,
                revision.origin,
                revision.domain_version,
                revision.edit_summary,
                revision.content_hash
            FROM public.project_contexts AS context
            JOIN public.project_context_revisions AS revision
              ON revision.revision_id = context.current_revision_id
             AND revision.project_id = context.project_id
            WHERE context.user_name = %s AND context.project_id = %s
            """,
            (user_name, project_id),
        )
        return None if row is None else ContextRevisionRecord.model_validate(row)

    async def list_revisions(
        self,
        *,
        user_name: str,
        project_id: str,
        limit: int = 50,
        before_number: int | None = None,
    ) -> list[dict]:
        """Context's revisions, newest first, each with its block count.

        ``change`` names what made the revision: a conversation, a user note,
        a forget, an edit of CONTEXT.md or a restore.
        """

        user_name, project_id = self._scope(user_name, project_id, "list_revisions")
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 500:
            raise ValueError("limit must be an integer from 1 to 500")
        if before_number is not None and (
            not isinstance(before_number, int) or isinstance(before_number, bool)
        ):
            raise ValueError("before_number must be an integer")
        rows = await self._fetch_all(
            "list_revisions",
            """
            SELECT
                revision.revision_id,
                revision.revision_number,
                revision.parent_revision_id,
                revision.origin,
                revision.domain_version,
                revision.edit_summary,
                revision.maintained,
                revision.created_at,
                semantic_window.policy_snapshot ->> 'kind' AS window_kind,
                (SELECT count(*) FROM public.project_context_revision_blocks AS membership
                 WHERE membership.revision_id = revision.revision_id
                   AND membership.project_id = revision.project_id) AS block_count,
                revision.revision_id = context.current_revision_id AS is_current
            FROM public.project_context_revisions AS revision
            JOIN public.project_contexts AS context
              ON context.project_id = revision.project_id
            LEFT JOIN public.project_semantic_windows AS semantic_window
              ON semantic_window.window_id = revision.window_id
             AND semantic_window.project_id = revision.project_id
            WHERE revision.project_id = %s
              AND context.user_name = %s
              AND (%s::integer IS NULL OR revision.revision_number < %s::integer)
            ORDER BY revision.revision_number DESC
            LIMIT %s
            """,
            (project_id, user_name, before_number, before_number, limit),
        )
        return [
            {
                **{key: value for key, value in row.items() if key != "window_kind"},
                "change": _REVISION_CHANGES.get(row["window_kind"], row["origin"]),
            }
            for row in rows
        ]

    async def get_forgotten_block_reasons(
        self,
        block_ids,
        *,
        user_name: str,
        project_id: str,
    ) -> dict[UUID, str]:
        """For each given block a forget covers, ``erased`` or ``forgotten``."""

        user_name, project_id = self._scope(
            user_name, project_id, "get_forgotten_block_reasons"
        )
        block_ids = [self._uuid(block_id, "block_id") for block_id in block_ids]
        if not block_ids:
            return {}
        owned = await self._fetch_one(
            "get_forgotten_block_reasons",
            "SELECT 1 FROM public.projects WHERE project_id = %s AND user_name = %s",
            (project_id, user_name),
        )
        if owned is None:
            return {}
        rows = await self._fetch_all(
            "get_forgotten_block_reasons",
            FORGOTTEN_CONTEXT_BLOCKS_SQL,
            forgotten_blocks_params(project_id, block_ids),
        )
        return {UUID(str(row["block_id"])): str(row["reason"]) for row in rows}

    async def get_projection_state(
        self,
        *,
        user_name: str,
        project_id: str,
    ) -> ContextProjectionState | None:
        """Return the owned projection checkpoint without reading filesystem state."""

        user_name, project_id = self._scope(user_name, project_id, "get_projection_state")
        row = await self._fetch_one(
            "get_projection_state",
            """
            SELECT
                project_id,
                current_revision_id,
                projection_revision_id,
                projection_hash,
                projection_pending_revision_id,
                projection_pending_hash,
                projection_failure_code,
                projection_failure_summary,
                projection_failure_at
            FROM public.project_contexts
            WHERE user_name = %s AND project_id = %s
            """,
            (user_name, project_id),
        )
        return None if row is None else ContextProjectionState.model_validate(row)

    async def get_revision(
        self,
        revision_id: UUID | str,
        *,
        user_name: str,
        project_id: str,
    ) -> ContextRevisionRecord | None:
        """Return an owned immutable revision without its block materialization."""

        user_name, project_id = self._scope(user_name, project_id, "get_revision")
        revision_id = self._uuid(revision_id, "revision_id")
        row = await self._fetch_one(
            "get_revision",
            """
            SELECT
                revision.revision_id,
                revision.project_id,
                revision.revision_number,
                revision.parent_revision_id,
                revision.window_id,
                revision.origin,
                revision.domain_version,
                revision.edit_summary,
                revision.content_hash
            FROM public.project_context_revisions AS revision
            JOIN public.projects AS project
              ON project.project_id = revision.project_id
            WHERE revision.revision_id = %s
              AND revision.project_id = %s
              AND project.user_name = %s
            """,
            (revision_id, project_id, user_name),
        )
        return None if row is None else ContextRevisionRecord.model_validate(row)

    async def get_revision_blocks(
        self,
        revision_id: UUID | str,
        *,
        user_name: str,
        project_id: str,
    ) -> list[ContextBlockRecord]:
        """Reload a revision's exact immutable block versions in stored order."""

        user_name, project_id = self._scope(user_name, project_id, "get_revision_blocks")
        revision_id = self._uuid(revision_id, "revision_id")
        rows = await self._fetch_all(
            "get_revision_blocks",
            """
            SELECT
                block.block_id,
                block.project_id,
                block.section_key,
                block.markdown,
                block.content_hash,
                block.assertion_kind,
                block.supersedes_block_id,
                block.source_time_ms
            FROM public.project_context_revision_blocks AS membership
            JOIN public.project_context_revisions AS revision
              ON revision.revision_id = membership.revision_id
             AND revision.project_id = membership.project_id
            JOIN public.projects AS project
              ON project.project_id = revision.project_id
            JOIN public.project_context_blocks AS block
              ON block.block_id = membership.block_id
             AND block.project_id = membership.project_id
            WHERE membership.revision_id = %s
              AND membership.project_id = %s
              AND project.user_name = %s
            ORDER BY membership.ordinal ASC
            """,
            (revision_id, project_id, user_name),
        )
        return [ContextBlockRecord.model_validate(row) for row in rows]

    async def get_snapshot(
        self,
        revision_id: UUID | str,
        *,
        user_name: str,
        project_id: str,
    ) -> ContextSnapshot | None:
        """Return one complete persisted Context snapshot or ``None`` when absent."""

        revision = await self.get_revision(
            revision_id,
            user_name=user_name,
            project_id=project_id,
        )
        if revision is None:
            return None
        return ContextSnapshot(
            **revision.model_dump(),
            blocks=await self.get_revision_blocks(
                revision.revision_id,
                user_name=user_name,
                project_id=project_id,
            ),
        )

    async def get_maintenance_state(
        self,
        revision_id: UUID | str,
        *,
        user_name: str,
        project_id: str,
    ) -> ContextMaintenanceState:
        """Episodes since the last maintained revision, and each block's age."""

        user_name, project_id = self._scope(user_name, project_id, "get_maintenance_state")
        revision_id = self._uuid(revision_id, "revision_id")
        rows = await self._fetch_all(
            "get_maintenance_state",
            """
            WITH revision_episodes AS (
                SELECT revision.revision_number, revision.maintained,
                       count(link.episode_id) AS episodes
                FROM public.project_context_revisions AS revision
                JOIN public.projects AS project
                  ON project.project_id = revision.project_id
                LEFT JOIN public.project_semantic_window_episodes AS link
                  ON link.window_id = revision.window_id
                 AND link.project_id = revision.project_id
                WHERE revision.project_id = %(project_id)s
                  AND project.user_name = %(user_name)s
                GROUP BY revision.revision_number, revision.maintained
            ),
            born AS (
                SELECT member.block_id, min(revision.revision_number) AS revision_number
                FROM public.project_context_revision_blocks AS member
                JOIN public.project_context_revisions AS revision
                  ON revision.revision_id = member.revision_id
                 AND revision.project_id = member.project_id
                WHERE member.project_id = %(project_id)s
                  AND member.block_id IN (
                      SELECT block_id FROM public.project_context_revision_blocks
                      WHERE revision_id = %(revision_id)s AND project_id = %(project_id)s
                  )
                GROUP BY member.block_id
            ),
            ages AS (
                SELECT born.block_id, coalesce(sum(later.episodes), 0) AS age
                FROM born
                LEFT JOIN revision_episodes AS later
                  ON later.revision_number > born.revision_number
                GROUP BY born.block_id
            ),
            since AS (
                SELECT coalesce(sum(episodes), 0) AS since FROM revision_episodes
                WHERE revision_number > (
                    SELECT coalesce(max(revision_number), 0)
                    FROM revision_episodes WHERE maintained
                )
            )
            -- One row even when the revision has no blocks, so the count of
            -- episodes since maintenance is never lost.
            SELECT ages.block_id, ages.age, since.since
            FROM since LEFT JOIN ages ON true
            """,
            {"project_id": project_id, "user_name": user_name, "revision_id": revision_id},
        )
        return ContextMaintenanceState(
            episodes_since_maintenance=int(rows[0]["since"]) if rows else 0,
            block_ages={
                UUID(str(row["block_id"])): int(row["age"])
                for row in rows if row["block_id"] is not None
            },
        )

    async def get_revision_impact_block_ids(
        self,
        revision_id: UUID | str,
        *,
        user_name: str,
        project_id: str,
    ) -> frozenset[UUID]:
        """Reload the persisted Context impact closure for one revision."""

        user_name, project_id = self._scope(
            user_name, project_id, "get_revision_impact_block_ids"
        )
        revision_id = self._uuid(revision_id, "revision_id")
        rows = await self._fetch_all(
            "get_revision_impact_block_ids",
            """
            SELECT impact.block_id
            FROM public.project_context_revision_impact_blocks AS impact
            JOIN public.project_context_revisions AS revision
              ON revision.revision_id = impact.revision_id
             AND revision.project_id = impact.project_id
            JOIN public.projects AS project
              ON project.project_id = revision.project_id
            WHERE impact.revision_id = %s
              AND impact.project_id = %s
              AND project.user_name = %s
            """,
            (revision_id, project_id, user_name),
        )
        return frozenset(UUID(str(row["block_id"])) for row in rows)

    async def get_committed_window_affected_entity_ids(
        self,
        window_id: UUID | str,
        *,
        user_name: str,
        project_id: str,
    ) -> tuple[int, ...]:
        """Return the entity IDs one owned committed window resolved."""

        user_name, project_id = self._scope(
            user_name, project_id, "get_committed_window_affected_entity_ids"
        )
        window_id = self._uuid(window_id, "window_id")
        rows = await self._fetch_all(
            "get_committed_window_affected_entity_ids",
            """
            SELECT DISTINCT occurrence.resolved_entity_id AS entity_id
            FROM public.project_semantic_windows AS semantic_window
            JOIN public.message_entity_occurrences AS occurrence
              ON occurrence.window_id = semantic_window.window_id
             AND occurrence.project_id = semantic_window.project_id
            WHERE semantic_window.window_id = %s
              AND semantic_window.user_name = %s
              AND semantic_window.project_id = %s
              AND semantic_window.stage = 'knowledge_committed'
            ORDER BY occurrence.resolved_entity_id ASC
            """,
            (window_id, user_name, project_id),
        )
        return tuple(int(row["entity_id"]) for row in rows)

    async def get_block_supports(
        self,
        block_ids: list[UUID | str],
        *,
        user_name: str,
        project_id: str,
    ) -> dict[UUID, tuple[ContextBlockSupportRecord, ...]]:
        """Return typed supports for current Context block versions only."""

        user_name, project_id = self._scope(user_name, project_id, "get_block_supports")
        ids = [self._uuid(block_id, "block_id") for block_id in block_ids]
        if not ids:
            return {}
        rows = await self._fetch_all(
            "get_block_supports",
            """
            SELECT support.block_id,
                   support.project_id,
                   support.message_id,
                   support.session_id,
                   support.support_kind,
                   support.source_ref_id
            FROM public.project_context_block_supports AS support
            JOIN public.project_context_blocks AS block
              ON block.block_id = support.block_id
             AND block.project_id = support.project_id
            JOIN public.projects AS project
              ON project.project_id = block.project_id
            WHERE support.project_id = %s
              AND project.user_name = %s
              AND support.block_id = ANY(%s)
            ORDER BY support.block_id, support.message_id, support.source_ref_id
            """,
            (project_id, user_name, ids),
        )
        grouped: dict[UUID, list[ContextBlockSupportRecord]] = {}
        for row in rows:
            support = ContextBlockSupportRecord.model_validate(row)
            grouped.setdefault(support.block_id, []).append(support)
        return {
            block_id: tuple(supports) for block_id, supports in grouped.items()
        }

    async def get_window_snapshot(
        self,
        window_id: UUID | str,
        *,
        user_name: str,
        project_id: str,
    ) -> ContextSnapshot | None:
        """Return a Context revision already committed for one semantic window."""

        user_name, project_id = self._scope(user_name, project_id, "get_window_snapshot")
        window_id = self._uuid(window_id, "window_id")
        row = await self._fetch_one(
            "get_window_snapshot",
            """
            SELECT revision_id
            FROM public.project_context_revisions
            WHERE window_id = %s AND project_id = %s
            """,
            (window_id, project_id),
        )
        if row is None:
            return None
        return await self.get_snapshot(
            row["revision_id"],
            user_name=user_name,
            project_id=project_id,
        )

    @staticmethod
    def _scope(user_name: str, project_id: str, operation: str) -> tuple[str, str]:
        return (
            require_scope_value(user_name, "user_name", operation),
            require_scope_value(project_id, "project_id", operation),
        )

    @staticmethod
    def _uuid(value: UUID | str, field: str) -> UUID:
        try:
            return value if isinstance(value, UUID) else UUID(str(value))
        except (TypeError, ValueError, AttributeError) as exc:
            raise ValueError(f"{field} must be a UUID") from exc
