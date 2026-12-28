"""Reads behind user-global entity maintenance: duplicate signals, the checks
already made on them, and the project versions a merge plan depends on."""

from __future__ import annotations

from typing import Any, Iterable

# Leaves out pairs with an open or dismissed merge review, or a dismissed
# check. Takes the user name twice.
_SKIP_HANDLED = """
            WHERE NOT EXISTS (
                SELECT 1 FROM public.maintenance_reviews review
                WHERE review.user_name = %s AND review.kind = 'entity_merge'
                  AND review.status IN ('open', 'dismissed')
                  AND review.dedupe_key IN (
                      p.entity_a_id || ':' || p.entity_b_id,
                      p.entity_b_id || ':' || p.entity_a_id))
              AND NOT EXISTS (
                SELECT 1 FROM public.entity_duplicate_checks dismissed
                WHERE dismissed.user_name = %s AND dismissed.verdict = 'dismissed'
                  AND dismissed.entity_a_id = p.entity_a_id
                  AND dismissed.entity_b_id = p.entity_b_id)
            """


class EntityMaintenanceReader:
    def __init__(self, client) -> None:
        self.client = client

    async def active_entity_names(self, *, user_name: str) -> dict[int, str]:
        """Every active entity's name, leaving out the user's own entity."""

        rows = await self.client.fetch_all(
            "SELECT entity_id, canonical_name FROM public.entities "
            "WHERE user_name = %s AND status = 'active' AND entity_id <> 1",
            (user_name,),
        )
        return {int(row["entity_id"]): row["canonical_name"] or "" for row in rows}

    async def duplicate_candidates(
        self,
        *,
        user_name: str,
        name_forms: list[tuple[int, int]],
        skip_handled: bool,
        limit: int,
        offset: int,
    ) -> list[dict[str, Any]]:
        """Pairs of active entities with the same name, an alias of the
        other's name, or (for ``name_forms``) a shorter form of it given the
        same type somewhere; most referenced first."""

        handled_filter = _SKIP_HANDLED if skip_handled else ""
        handled_params: tuple[Any, ...] = (user_name, user_name) if skip_handled else ()
        return await self.client.fetch_all(
            f"""
            WITH active AS (
                SELECT e.entity_id, e.canonical_name,
                       lower(regexp_replace(btrim(e.canonical_name), '\\s+', ' ', 'g')) AS normalized_name
                FROM public.entities e
                WHERE e.user_name = %s AND e.status = 'active'
                  AND e.entity_id <> 1
            ), found AS (
                SELECT a.entity_id AS entity_a_id,
                       b.entity_id AS entity_b_id,
                       a.canonical_name AS name_a,
                       b.canonical_name AS name_b,
                       CASE WHEN a.normalized_name = b.normalized_name
                            THEN 'canonical_name' ELSE 'alias' END AS signal,
                       CASE WHEN a.normalized_name = b.normalized_name
                            THEN 0 ELSE 1 END AS strength
                FROM active a
                JOIN active b ON b.entity_id > a.entity_id
                WHERE a.normalized_name = b.normalized_name
                   OR EXISTS (
                       SELECT 1 FROM public.entity_aliases alias
                       WHERE alias.entity_id = a.entity_id
                         AND lower(regexp_replace(btrim(alias.alias), '\\s+', ' ', 'g'))
                             = b.normalized_name
                   )
                   OR EXISTS (
                       SELECT 1 FROM public.entity_aliases alias
                       WHERE alias.entity_id = b.entity_id
                         AND lower(regexp_replace(btrim(alias.alias), '\\s+', ' ', 'g'))
                             = a.normalized_name
                   )
                UNION ALL
                -- One name a shorter form of the other ("P. Raman", "Priya Raman"),
                -- for entities given the same type somewhere ("Priya" the
                -- person is not paired with "Priya Labs" the company).
                SELECT a.entity_id, b.entity_id, a.canonical_name, b.canonical_name,
                       'name_form', 2
                FROM unnest(%s::bigint[], %s::bigint[]) AS form(a_id, b_id)
                JOIN active a ON a.entity_id = form.a_id
                JOIN active b ON b.entity_id = form.b_id
                WHERE EXISTS (
                    SELECT 1
                    FROM public.project_entity_contexts type_a
                    JOIN public.project_entity_contexts type_b
                      ON type_b.entity_type = type_a.entity_type
                    WHERE type_a.entity_id = a.entity_id AND type_a.user_name = %s
                      AND type_b.entity_id = b.entity_id AND type_b.user_name = %s
                )
            ), pairs AS (
                SELECT DISTINCT ON (entity_a_id, entity_b_id)
                       entity_a_id, entity_b_id, name_a, name_b, signal
                FROM found
                ORDER BY entity_a_id, entity_b_id, strength
            )
            SELECT p.entity_a_id, p.entity_b_id, p.name_a, p.name_b, p.signal,
                   COALESCE(array_agg(DISTINCT context.project_id)
                            FILTER (WHERE context.project_id IS NOT NULL), '{{}}') AS project_ids,
                   (SELECT count(DISTINCT ref.message_id) FROM public.message_entity_refs ref
                    WHERE ref.entity_id IN (p.entity_a_id, p.entity_b_id)) AS message_ref_count
            FROM pairs p
            LEFT JOIN public.project_entity_contexts context
              ON context.entity_id IN (p.entity_a_id, p.entity_b_id)
            {handled_filter}
            GROUP BY p.entity_a_id, p.entity_b_id, p.name_a, p.name_b, p.signal
            ORDER BY message_ref_count DESC, p.entity_a_id, p.entity_b_id
            LIMIT %s OFFSET %s
            """,
            (
                user_name, [a for a, _ in name_forms], [b for _, b in name_forms],
                user_name, user_name,
                *handled_params, limit, offset,
            ),
        )

    async def settled_merge_review_keys(self, *, user_name: str, dedupe_keys: list[str]) -> set[str]:
        """Those of these merge review keys with an open or dismissed review."""

        rows = await self.client.fetch_all(
            """SELECT dedupe_key FROM public.maintenance_reviews
                   WHERE user_name = %s AND kind = 'entity_merge'
                     AND status IN ('open', 'dismissed') AND dedupe_key = ANY(%s)""",
            (user_name, dedupe_keys),
        )
        return {row["dedupe_key"] for row in rows}

    async def duplicate_checks(self, *, user_name: str) -> dict[tuple[int, int], dict[str, Any]]:
        """Each checked pair's state hash and verdict, by pair."""

        rows = await self.client.fetch_all(
            """SELECT entity_a_id, entity_b_id, state_hash, verdict
                   FROM public.entity_duplicate_checks WHERE user_name = %s""",
            (user_name,),
        )
        return {(int(row["entity_a_id"]), int(row["entity_b_id"])): row for row in rows}

    async def blocked_duplicates(self, *, user_name: str) -> list[dict[str, Any]]:
        """Confirmed pairs waiting for the user to choose a type or topic,
        newest first, leaving out those already reviewed."""

        return await self.client.fetch_all(
            """SELECT check_row.entity_a_id, check_row.entity_b_id, check_row.advice,
                      check_row.checked_at, a.canonical_name AS name_a, b.canonical_name AS name_b
               FROM public.entity_duplicate_checks check_row
               JOIN public.entities a ON a.entity_id = check_row.entity_a_id AND a.status = 'active'
               JOIN public.entities b ON b.entity_id = check_row.entity_b_id AND b.status = 'active'
               WHERE check_row.user_name = %s AND check_row.verdict = 'blocked'
                 AND NOT EXISTS (
                     SELECT 1 FROM public.maintenance_reviews review
                     WHERE review.user_name = check_row.user_name AND review.kind = 'entity_merge'
                       AND review.status IN ('open', 'dismissed', 'applied')
                       AND review.dedupe_key IN (
                           check_row.entity_a_id || ':' || check_row.entity_b_id,
                           check_row.entity_b_id || ':' || check_row.entity_a_id))
               ORDER BY check_row.checked_at DESC""",
            (user_name,),
        )

    async def definition_versions(
        self, *, user_name: str, project_ids: Iterable[str], cur=None
    ) -> dict[str, int]:
        """Each project's domain version (0 when it has none)."""

        query = """
            SELECT project_id, COALESCE((domain_config->>'version')::integer, 0) AS version
            FROM public.projects
            WHERE user_name = %s AND project_id = ANY(%s)
            """
        args = (user_name, list(project_ids))
        if cur is None:
            rows = await self.client.fetch_all(query, args)
        else:
            await cur.execute(query, args)
            rows = await cur.fetchall()
        return {str(row["project_id"]): int(row["version"] or 0) for row in rows}


    async def messages(self, *, user_name: str, message_ids: list[int]) -> list[dict[str, Any]]:
        """These messages' project, role and text, newest first."""

        return await self.client.fetch_all(
            """
            SELECT message_id, project_id, role, content
            FROM public.messages
            WHERE user_name = %s AND message_id = ANY(%s)
            ORDER BY message_id DESC
            """,
            (user_name, message_ids),
        )

    async def episode_summaries(
        self, *, user_name: str, episode_ids: list[str], project_ids: list[str]
    ) -> list[dict[str, Any]]:
        return await self.client.fetch_all(
            """
            SELECT episode.episode_id, episode.project_id, episode.summary
            FROM public.episodes AS episode
            JOIN public.projects AS project
              ON project.project_id = episode.project_id
            WHERE project.user_name = %s
              AND episode.episode_id = ANY(%s)
              AND episode.project_id = ANY(%s)
            ORDER BY episode.project_id, episode.episode_id
            """,
            (user_name, episode_ids, project_ids),
        )


__all__ = ["EntityMaintenanceReader"]
