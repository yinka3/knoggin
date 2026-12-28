"""Writes behind applying and reopening a project's JEV correction reviews.

Every method runs inside the caller's transaction (``cur``): the caller locks
rows, checks them against the review, then writes.
"""

from __future__ import annotations

from typing import Any


class ProjectMaintenanceWriter:
    async def lock_project_domain(self, cur, *, user_name: str, project_id: str) -> dict[str, Any] | None:
        """Lock the project row; its status and domain configuration."""

        await cur.execute(
            """SELECT status, domain_config FROM public.projects
                       WHERE user_name = %s AND project_id = %s FOR UPDATE""",
            (user_name, project_id),
        )
        return await cur.fetchone()

    async def lock_project_domain_version(
        self, cur, *, user_name: str, project_id: str
    ) -> dict[str, Any] | None:
        """Lock the project row; its status and domain version."""

        await cur.execute(
            """SELECT status, domain_config ->> 'version' AS domain_version
                   FROM public.projects WHERE user_name = %s AND project_id = %s
                   FOR UPDATE""",
            (user_name, project_id),
        )
        return await cur.fetchone()

    async def lock_review_status(
        self, cur, *, review_id: str, user_name: str, project_id: str
    ) -> str | None:
        await cur.execute(
            """SELECT status FROM public.maintenance_reviews
                       WHERE review_id = %s AND user_name = %s AND project_id = %s
                       FOR UPDATE""",
            (review_id, user_name, project_id),
        )
        row = await cur.fetchone()
        return None if row is None else row["status"]

    async def lock_identity_occurrences(
        self, cur, *, window_id, project_id: str, occurrence_key: str
    ) -> list[dict[str, Any]]:
        await cur.execute(
            """SELECT message_id FROM public.message_entity_occurrences
                       WHERE window_id = %s AND project_id = %s
                         AND identity_decision_key = %s FOR UPDATE""",
            (window_id, project_id, occurrence_key),
        )
        return await cur.fetchall()

    async def lock_corrected_occurrences(
        self, cur, *, window_id, project_id: str, occurrence_key: str,
        review_id: str, corrected_entity_id: int,
    ) -> list[dict[str, Any]]:
        """Lock the occurrences this review corrected to this entity."""

        await cur.execute(
            """SELECT message_id FROM public.message_entity_occurrences
                       WHERE window_id = %s AND project_id = %s
                         AND identity_decision_key = %s
                         AND human_correction_review_id = %s
                         AND corrected_entity_id = %s FOR UPDATE""",
            (window_id, project_id, occurrence_key, review_id, corrected_entity_id),
        )
        return await cur.fetchall()

    async def release_identity_correction(
        self, cur, *, project_id: str, review_id: str, corrected_entity_id: int
    ) -> None:
        """Let later passes change the occurrences this review corrected; the
        correction itself stays recorded."""

        for table in (
            "message_entity_occurrences",
            "episode_entity_occurrences",
        ):
            await cur.execute(
                f"""UPDATE public.{table}
                            SET human_correction_review_id = NULL
                            WHERE project_id = %s AND human_correction_review_id = %s
                              AND corrected_entity_id = %s""",
                (project_id, review_id, corrected_entity_id),
            )

    async def release_entity_context_correction(
        self, cur, *, user_name: str, project_id: str, entity_id: int, review_id: str
    ) -> dict[str, Any] | None:
        """Let later changes move an entity's type and topic again; its
        current type and topic, or None when this review does not hold them."""

        await cur.execute(
            """UPDATE public.project_entity_contexts
                       SET human_correction_review_id = NULL,
                           updated_at_ms = floor(extract(epoch from clock_timestamp()) * 1000)::bigint
                       WHERE user_name = %s AND project_id = %s AND entity_id = %s
                         AND human_correction_review_id = %s
                       RETURNING entity_type, topic""",
            (user_name, project_id, entity_id, review_id),
        )
        return await cur.fetchone()

    async def lock_entity_context(
        self, cur, *, user_name: str, project_id: str, entity_id: int
    ) -> dict[str, Any] | None:
        await cur.execute(
            """SELECT entity_type, topic, human_correction_review_id
                   FROM public.project_entity_contexts
                   WHERE user_name = %s AND project_id = %s AND entity_id = %s
                   FOR UPDATE""",
            (user_name, project_id, entity_id),
        )
        return await cur.fetchone()

    async def correct_entity_context(
        self, cur, *, user_name: str, project_id: str, entity_id: int,
        entity_type: str, topic: str, review_id: str,
    ) -> None:
        """Set an entity's type and topic, held by this review."""

        await cur.execute(
            """UPDATE public.project_entity_contexts
                   SET entity_type = %s, topic = %s,
                       human_correction_review_id = %s,
                       updated_at_ms = floor(extract(epoch from clock_timestamp()) * 1000)::bigint
                   WHERE user_name = %s AND project_id = %s AND entity_id = %s""",
            (entity_type, topic, review_id, user_name, project_id, entity_id),
        )

    async def live_observation_ids_for_entity(
        self, cur, *, user_name: str, project_id: str, entity_id: int
    ) -> list[int]:
        """Live relationship observations with this entity at either end."""

        await cur.execute(
            """SELECT observation_id FROM public.relationship_observations
                       WHERE user_name = %s AND project_id = %s AND retired_at IS NULL
                         AND (source_entity_id = %s OR target_entity_id = %s)""",
            (user_name, project_id, entity_id, entity_id),
        )
        return [int(row["observation_id"]) for row in await cur.fetchall()]


__all__ = ["ProjectMaintenanceWriter"]
