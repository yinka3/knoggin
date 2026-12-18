"""PostgreSQL cursor and bounded relationship-evidence reads for conflict review."""

from __future__ import annotations

from typing import Any

from common.scoping import require_scope_value
from core.knowledge.conflict.conflicts import ConflictDiscoveryCursor
from core.knowledge.db.readers.forgotten_notes import forgotten_support_sql


class ConflictDiscoveryReader:
    """Uses one durable cursor per project, without leases or continuations."""

    def __init__(self, client) -> None:
        self.client = client

    async def get_cursor(
        self,
        *,
        user_name: str,
        project_id: str,
    ) -> ConflictDiscoveryCursor:
        user_name = require_scope_value(user_name, "user_name", "get_conflict_cursor")
        project_id = require_scope_value(project_id, "project_id", "get_conflict_cursor")
        await self.client.execute(
            """
            INSERT INTO public.maintenance_review_checkpoints (
                user_name, project_id
            )
            VALUES (%s, %s)
            ON CONFLICT (user_name, project_id) DO NOTHING
            """,
            (user_name, project_id),
        )
        row = await self.client.fetch_one(
            """
            SELECT last_reviewed_observation_id
            FROM public.maintenance_review_checkpoints
            WHERE user_name = %s AND project_id = %s
            """,
            (user_name, project_id),
        )
        if row is None:
            raise RuntimeError("Conflict checkpoint was not created")
        return ConflictDiscoveryCursor(
            user_name=user_name,
            project_id=project_id,
            last_reviewed_observation_id=int(row["last_reviewed_observation_id"]),
        )

    async def get_seed_observations(
        self,
        cursor: ConflictDiscoveryCursor,
        *,
        max_span_days: int,
        limit: int = 128,
    ) -> list[dict[str, Any]]:
        if max_span_days < 1:
            raise ValueError("Conflict discovery max_span_days must be positive")
        if limit < 1:
            raise ValueError("Conflict discovery seed limit must be positive")
        rows = await self.client.fetch_all(
            self._observation_query(
                """
                AND observation.observation_id > %s
                ORDER BY observation.observation_id
                LIMIT %s
                """
            ),
            (
                cursor.user_name,
                cursor.project_id,
                cursor.last_reviewed_observation_id,
                limit,
            ),
        )
        if not rows:
            return []
        max_span_ms = max_span_days * 86_400_000
        anchor_ms = int(rows[0]["observed_at_ms"])
        seeds = []
        for row in rows:
            if abs(int(row["observed_at_ms"]) - anchor_ms) > max_span_ms:
                break
            seeds.append(row)
        return seeds

    async def get_direct_neighborhood(
        self,
        *,
        user_name: str,
        project_id: str,
        entity_ids: list[int],
        limit: int = 128,
    ) -> list[dict[str, Any]]:
        """Return a bounded recent evidence slice touching the supplied endpoints."""

        user_name = require_scope_value(user_name, "user_name", "get_direct_neighborhood")
        project_id = require_scope_value(project_id, "project_id", "get_direct_neighborhood")
        if not entity_ids:
            return []
        if limit < 1:
            raise ValueError("Conflict discovery neighborhood limit must be positive")
        rows = await self.client.fetch_all(
            self._observation_query(
                """
                AND (
                    observation.source_entity_id = ANY(%s)
                    OR observation.target_entity_id = ANY(%s)
                )
                ORDER BY observation.observation_id DESC
                LIMIT %s
                """
            ),
            (user_name, project_id, entity_ids, entity_ids, limit),
        )
        return list(reversed(rows))

    async def advance(
        self,
        cursor: ConflictDiscoveryCursor,
        *,
        last_reviewed_observation_id: int,
        cur=None,
    ) -> None:
        if last_reviewed_observation_id < cursor.last_reviewed_observation_id:
            raise ValueError("Conflict discovery cursor cannot move backwards")
        query = """
            UPDATE public.maintenance_review_checkpoints
            SET last_reviewed_observation_id = GREATEST(
                    last_reviewed_observation_id, %s
                ),
                last_completed_at = now(),
                updated_at = now()
            WHERE user_name = %s AND project_id = %s
        """
        params = (
            last_reviewed_observation_id,
            cursor.user_name,
            cursor.project_id,
        )
        if cur is not None:
            await cur.execute(query, params)
            return
        await self.client.execute(query, params)

    @staticmethod
    def _observation_query(suffix: str) -> str:
        return f"""
            SELECT
                observation.observation_id,
                observation.relationship_id,
                observation.semantic_window_id,
                observation.source_entity_id,
                source.canonical_name AS source_entity_name,
                observation.target_entity_id,
                target.canonical_name AS target_entity_name,
                source_context.entity_type AS source_type,
                target_context.entity_type AS target_type,
                observation.observed_relationship_label,
                observation.interpretation_source,
                CASE WHEN {forgotten_support_sql("observation")}
                     THEN NULL ELSE observation.context END AS context,
                observation.observed_at_ms,
                CASE WHEN EXISTS (
                    SELECT 1
                    FROM public.relationship_observation_messages AS message_support
                    WHERE message_support.observation_id = observation.observation_id
                      AND message_support.project_id = observation.project_id
                ) THEN 'conversation' ELSE 'independent' END AS evidence_origin
            FROM public.relationship_observations observation
            JOIN public.entities source ON source.entity_id = observation.source_entity_id
            JOIN public.entities target ON target.entity_id = observation.target_entity_id
            LEFT JOIN public.project_entity_contexts source_context
              ON source_context.project_id = observation.project_id
             AND source_context.entity_id = observation.source_entity_id
            LEFT JOIN public.project_entity_contexts target_context
              ON target_context.project_id = observation.project_id
             AND target_context.entity_id = observation.target_entity_id
            WHERE observation.user_name = %s
              AND observation.project_id = %s
              AND observation.retired_at IS NULL
            {suffix}
        """  # noqa: S608
