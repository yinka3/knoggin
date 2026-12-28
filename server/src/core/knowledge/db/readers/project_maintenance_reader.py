"""Reads behind a project's maintenance reviews: stuck exchanges, the state a
JEV correction review checks, and what applying one would touch.

Methods that take ``cur`` read inside the caller's transaction when given
one, so its row locks hold; otherwise they read on their own.
"""

from __future__ import annotations

from typing import Any


class ProjectMaintenanceReader:
    def __init__(self, client) -> None:
        self.client = client

    async def _all(self, query, args, cur=None) -> list[dict[str, Any]]:
        if cur is None:
            return await self.client.fetch_all(query, args)
        await cur.execute(query, args)
        return await cur.fetchall()

    async def _one(self, query, args, cur=None) -> dict[str, Any] | None:
        if cur is None:
            return await self.client.fetch_one(query, args)
        await cur.execute(query, args)
        return await cur.fetchone()

    async def orphaned_open_exchanges(
        self,
        *,
        user_name: str,
        project_id: str,
        stale_before_ms: int,
        live_session_ids: list[str],
        limit: int,
    ) -> list[dict[str, Any]]:
        """Open exchanges older than ``stale_before_ms`` in open sessions with
        no live owner, oldest first; each row carries the total count."""

        return await self.client.fetch_all(
            """
                SELECT message.session_id, message.message_id, message.timestamp_ms,
                       count(*) OVER () AS total_count
                FROM public.messages AS message
                JOIN public.sessions AS session
                  ON session.user_name = message.user_name
                 AND session.project_id = message.project_id
                 AND session.session_id = message.session_id
                WHERE message.user_name = %s
                  AND message.project_id = %s
                  AND message.role = 'user'
                  AND message.exchange_state = 'open'
                  AND message.timestamp_ms <= %s
                  AND session.status = 'open'
                  AND NOT (message.session_id = ANY(%s::text[]))
                ORDER BY message.timestamp_ms ASC, message.message_id ASC
                LIMIT %s
                """,
            (user_name, project_id, stale_before_ms, live_session_ids, limit),
        )

    async def entity_context(
        self, *, user_name: str, project_id: str, entity_id: int
    ) -> dict[str, Any] | None:
        """An entity's type and topic in the project, and the review whose
        correction holds them, if any."""

        return await self.client.fetch_one(
            """SELECT entity_type, topic, human_correction_review_id
                   FROM public.project_entity_contexts
                   WHERE user_name = %s AND project_id = %s AND entity_id = %s""",
            (user_name, project_id, entity_id),
        )

    async def identity_occurrences(
        self, *, window_id, project_id: str, occurrence_key: str, user_name: str, cur=None
    ) -> list[dict[str, Any]]:
        """The occurrences one JEV identity decision covers, with whether each
        still has its message reference and complete provenance."""

        return await self._all(
            """SELECT occurrence.message_id,
                      occurrence.pass_number, occurrence.occurrence_index,
                      occurrence.resolved_entity_id, occurrence.mention_text,
                      occurrence.corrected_entity_id,
                      occurrence.human_correction_review_id,
                      ref.entity_id IS NOT NULL AS ref_exists,
                      coalesce(ref.occurrence_provenance_complete, false)
                        AS provenance_complete,
                      semantic_window.stage AS window_stage
               FROM public.message_entity_occurrences AS occurrence
               JOIN public.project_semantic_windows AS semantic_window
                 ON semantic_window.window_id = occurrence.window_id
                AND semantic_window.project_id = occurrence.project_id
               LEFT JOIN public.message_entity_refs AS ref
                 ON ref.message_id = occurrence.message_id
                AND ref.entity_id = occurrence.resolved_entity_id
               WHERE occurrence.window_id = %s AND occurrence.project_id = %s
                 AND occurrence.identity_decision_key = %s
                 AND semantic_window.user_name = %s
               ORDER BY occurrence.message_id""",
            (window_id, project_id, occurrence_key, user_name),
            cur,
        )

    async def active_entity_in_project(
        self, *, entity_id: int, user_name: str, project_id: str, cur=None
    ) -> dict[str, Any] | None:
        """An active entity's name, type and topic in the project; None when
        it is not active there."""

        return await self._one(
            """SELECT entity.canonical_name, context.entity_type, context.topic
                   FROM public.entities AS entity
                   JOIN public.project_entity_contexts AS context
                     ON context.entity_id = entity.entity_id
                    AND context.user_name = entity.user_name
                   WHERE entity.entity_id = %s AND entity.user_name = %s
                     AND entity.status = 'active' AND context.project_id = %s""",
            (entity_id, user_name, project_id),
            cur,
        )

    async def cited_sources(
        self, *, source_ref_ids: list[str], project_id: str, user_name: str
    ) -> list[dict[str, Any]]:
        """Each captured source passage assistant messages cited: its title,
        version, and whether its document has changed or gone since."""

        return await self.client.fetch_all(
            """SELECT ref.source_ref_id::text AS source_ref_id, ref.content_hash,
                      coalesce(ref.metadata ->> 'document_name', ref.metadata ->> 'title',
                               ref.canonical_url, 'Captured source passage') AS title,
                      CASE WHEN ref.document_id IS NOT NULL AND
                          (document.document_id IS NULL OR document.status = 'deleted' OR
                           document.content_hash IS DISTINCT FROM ref.content_hash)
                      THEN true ELSE false END AS source_stale
               FROM public.message_source_refs AS ref
               JOIN public.messages AS message
                 ON message.message_id = ref.message_id
                AND message.project_id = ref.project_id
                AND message.session_id = ref.session_id
               LEFT JOIN public.project_documents AS document
                 ON document.document_id = ref.document_id
                AND document.project_id = ref.source_project_id
               WHERE ref.source_ref_id = ANY(%s::uuid[]) AND ref.project_id = %s
                 AND message.user_name = %s AND message.role = 'assistant'""",
            (source_ref_ids, project_id, user_name),
        )

    # What an identity reassignment would touch: the first 128 ids of each
    # kind and how many there are.

    async def _affected(self, query, args) -> tuple[tuple[str, ...], int]:
        rows = await self.client.fetch_all(
            f"""WITH affected AS ({query})
                    SELECT id, count(*) OVER () AS total FROM affected
                    ORDER BY id LIMIT 129""", args,
        )
        total = int(rows[0]["total"]) if rows else 0
        return tuple(str(row["id"]) for row in rows[:128]), total

    async def affected_relationship_observations(
        self, *, user_name: str, project_id: str, message_ids: list[int], entity_id: int
    ) -> tuple[tuple[str, ...], int]:
        """Live relationship observations with this entity at either end that
        these messages support."""

        return await self._affected(
            """SELECT DISTINCT observation.observation_id::text AS id
               FROM public.relationship_observations AS observation
               JOIN public.relationship_observation_messages AS support
                 ON support.observation_id = observation.observation_id
                AND support.project_id = observation.project_id
               WHERE observation.user_name = %s AND observation.project_id = %s
                 AND support.message_id = ANY(%s)
                 AND (observation.source_entity_id = %s OR observation.target_entity_id = %s)
                 AND observation.retired_at IS NULL""",
            (user_name, project_id, message_ids, entity_id, entity_id),
        )

    async def affected_episodes(
        self, *, window_id, project_id: str, occurrence_key: str
    ) -> tuple[tuple[str, ...], int]:
        """Episodes linked to the occurrences one identity decision covers."""

        return await self._affected(
            """SELECT DISTINCT link.episode_id AS id
               FROM public.episode_entity_occurrences AS link
               JOIN public.message_entity_occurrences AS occurrence
                 ON occurrence.window_id = link.window_id
                AND occurrence.pass_number = link.pass_number
                AND occurrence.occurrence_index = link.occurrence_index
                AND occurrence.message_id = link.message_id
               WHERE occurrence.window_id = %s AND occurrence.project_id = %s
                 AND occurrence.identity_decision_key = %s""",
            (window_id, project_id, occurrence_key),
        )

    async def entity_occurs_elsewhere(
        self, *, project_id: str, message_ids: list[int], entity_id: int,
        window_id, occurrence_key: str,
    ) -> bool:
        """Whether these messages mention the entity outside this decision."""

        other = await self.client.fetch_one(
            """SELECT 1 FROM public.message_entity_occurrences
                   WHERE project_id = %s AND message_id = ANY(%s)
                     AND coalesce(corrected_entity_id, resolved_entity_id) = %s
                     AND NOT (window_id = %s AND identity_decision_key = %s)
                   LIMIT 1""",
            (project_id, message_ids, entity_id, window_id, occurrence_key),
        )
        return other is not None

    async def message_ref_provenance(
        self, *, message_id: int, entity_ids: list[int]
    ) -> dict[int, bool]:
        """For each of these entities the message refers to, whether its
        occurrence provenance is complete."""

        rows = await self.client.fetch_all(
            """SELECT entity_id, occurrence_provenance_complete
                   FROM public.message_entity_refs
                   WHERE message_id = %s AND entity_id = ANY(%s)""",
            (message_id, entity_ids),
        )
        return {row["entity_id"]: row["occurrence_provenance_complete"] for row in rows}

    async def episode_entity_provenance(
        self, *, episode_id, entity_ids: list[int]
    ) -> dict[int, bool]:
        rows = await self.client.fetch_all(
            """SELECT entity_id, occurrence_provenance_complete
                   FROM public.episode_entities
                   WHERE episode_id = %s AND entity_id = ANY(%s)""",
            (episode_id, entity_ids),
        )
        return {row["entity_id"]: row["occurrence_provenance_complete"] for row in rows}


__all__ = ["ProjectMaintenanceReader"]
